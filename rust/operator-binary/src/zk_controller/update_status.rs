//! The update_status step in the ZookeeperCluster controller.

use std::hash::Hasher;

use fnv::FnvHasher;
use snafu::{ResultExt, Snafu};
use stackable_operator::{
    client::Client,
    k8s_openapi::api::{apps::v1::StatefulSet, core::v1::ConfigMap},
    kube::core::DeserializeGuard,
    status::condition::{
        compute_conditions, operations::ClusterOperationsConditionBuilder,
        statefulset::StatefulSetConditionBuilder,
    },
    v2::cluster_status,
};
use strum::{EnumDiscriminants, IntoStaticStr};

use crate::{
    ZOOKEEPER_OPERATOR_NAME, built_info,
    crd::{OPERATOR_NAME, PRODUCT_NAME, v1alpha1},
    zk_controller::{Applied, CONTROLLER_NAME, KubernetesResources},
};

#[derive(Snafu, Debug, EnumDiscriminants)]
#[strum_discriminants(derive(IntoStaticStr))]
pub enum Error {
    #[snafu(display("failed to update status"))]
    ApplyStatus {
        source: stackable_operator::client::Error,
    },
}

type Result<T, E = Error> = std::result::Result<T, E>;

/// Patches the conditions in the status of the [`v1alpha1::ZookeeperCluster`] after a
/// reconciliation failed.
///
/// All other status fields are not part of the patch and keep their values. There are no applied
/// resources, so the deployed StatefulSets are listed instead.
///
/// `observedGeneration` is not changed, so that a value lower than `metadata.generation` shows
/// that the current spec is not applied.
///
/// The error is not part of the status. The controller publishes it as a Kubernetes Event.
///
/// `zk` may be invalid, i.e. it could not be deserialized. The status is updated in this case
/// as well.
pub async fn update_status_after_error(
    client: &Client,
    zk: &DeserializeGuard<v1alpha1::ZookeeperCluster>,
) {
    let stateful_sets = cluster_status::list_deployed_workloads::<StatefulSet>(
        client,
        &PRODUCT_NAME,
        &OPERATOR_NAME,
        &CONTROLLER_NAME,
        zk,
    )
    .await;
    let stateful_set_condition_builder =
        StatefulSetConditionBuilder::from_stateful_sets(stateful_sets);

    cluster_status::update_status_after_error(
        client,
        &zk.0,
        |zk| &zk.spec.cluster_operation,
        &[&stateful_set_condition_builder],
    )
    .await;
}

/// Computes the cluster status from the applied resources and patches it onto the
/// [`v1alpha1::ZookeeperCluster`].
///
/// Takes [`KubernetesResources<Applied>`] so the type system proves that the status derives from
/// applied resources, not merely built ones.
///
/// The status is only patched if it changed, so that the operator does not trigger its own watch.
pub async fn update_status(
    client: &Client,
    zk: &v1alpha1::ZookeeperCluster,
    applied: &KubernetesResources<Applied>,
) -> Result<()> {
    let status = build_status(
        zk,
        applied.stateful_sets.clone(),
        applied.discovery_config_map.as_ref(),
    );

    if zk.status.as_ref() != Some(&status) {
        client
            .apply_patch_status(ZOOKEEPER_OPERATOR_NAME, zk, &status)
            .await
            .context(ApplyStatusSnafu)?;
    }

    Ok(())
}

fn build_status(
    zk: &v1alpha1::ZookeeperCluster,
    stateful_sets: Vec<StatefulSet>,
    discovery_config_map: Option<&ConfigMap>,
) -> v1alpha1::ZookeeperClusterStatus {
    // ZooKeeper consists only of StatefulSets.
    let stateful_set_condition_builder =
        StatefulSetConditionBuilder::from_stateful_sets(Some(stateful_sets));

    let cluster_operation_cond_builder =
        ClusterOperationsConditionBuilder::new(&zk.spec.cluster_operation);

    // A paused reconciliation succeeds without applying the spec, so the operator version which
    // applied it keeps its value.
    let reconciled_by_operator_version = if zk.spec.cluster_operation.reconciliation_paused {
        zk.status
            .as_ref()
            .and_then(|status| status.reconciled_by_operator_version.clone())
    } else {
        Some(built_info::PKG_VERSION.to_owned())
    };

    v1alpha1::ZookeeperClusterStatus {
        discovery_hash: Some(discovery_hash(discovery_config_map)),
        conditions: compute_conditions(
            zk,
            &[
                &stateful_set_condition_builder,
                &cluster_operation_cond_builder,
            ],
        ),
        observed_generation: zk.metadata.generation,
        reconciled_by_operator_version,
    }
}

/// Hashes the resource version of the applied discovery ConfigMap, so that clients can tell when
/// the published connection details changed.
///
/// No ConfigMap (none built or re-emitted) or one without a resource version hashes nothing.
fn discovery_hash(discovery_config_map: Option<&ConfigMap>) -> String {
    // std's SipHasher is deprecated, and DefaultHasher is unstable across Rust releases.
    // We don't /need/ stability, but it's still nice to avoid spurious changes where possible.
    let mut discovery_hash = FnvHasher::with_key(0);

    if let Some(resource_version) =
        discovery_config_map.and_then(|config_map| config_map.metadata.resource_version.as_ref())
    {
        discovery_hash.write(resource_version.as_bytes())
    }

    // Serialize as a string to discourage users from trying to parse the value,
    // and to keep things flexible if we end up changing the hasher at some point.
    discovery_hash.finish().to_string()
}

#[cfg(test)]
mod tests {
    use stackable_operator::{
        k8s_openapi::api::apps::v1::{StatefulSetSpec, StatefulSetStatus},
        kube::api::ObjectMeta,
        status::condition::{ClusterCondition, ClusterConditionStatus, ClusterConditionType},
    };

    use super::*;

    /// A cluster at the given generation, as it is before its first reconciliation.
    fn zk(generation: i64) -> v1alpha1::ZookeeperCluster {
        let mut zk: v1alpha1::ZookeeperCluster = yaml_serde::from_str(
            r#"
            apiVersion: zookeeper.stackable.tech/v1alpha1
            kind: ZookeeperCluster
            metadata:
              name: simple-zookeeper
            spec:
              image:
                productVersion: "3.9.6"
              servers:
                roleGroups:
                  default:
                    replicas: 1
            "#,
        )
        .expect("the test YAML should be valid");
        zk.metadata.generation = Some(generation);
        zk
    }

    fn stateful_set(replicas: i32, available_replicas: i32) -> StatefulSet {
        StatefulSet {
            spec: Some(StatefulSetSpec {
                replicas: Some(replicas),
                ..StatefulSetSpec::default()
            }),
            status: Some(StatefulSetStatus {
                available_replicas: Some(available_replicas),
                ..StatefulSetStatus::default()
            }),
            ..StatefulSet::default()
        }
    }

    fn condition(
        conditions: &[ClusterCondition],
        type_: ClusterConditionType,
    ) -> &ClusterCondition {
        conditions
            .iter()
            .find(|condition| condition.type_ == type_)
            .expect("the condition should be set")
    }

    #[test]
    fn successful_reconciliation_sets_the_observed_generation_and_the_operator_version() {
        let status = build_status(&zk(2), vec![stateful_set(1, 1)], None);

        assert_eq!(Some(2), status.observed_generation);
        assert_eq!(
            Some(built_info::PKG_VERSION),
            status.reconciled_by_operator_version.as_deref()
        );
        assert_eq!(
            ClusterConditionStatus::True,
            condition(&status.conditions, ClusterConditionType::Available).status
        );
    }

    #[test]
    fn paused_reconciliation_keeps_the_operator_version() {
        let mut zk = zk(1);
        zk.status = Some(v1alpha1::ZookeeperClusterStatus {
            reconciled_by_operator_version: Some("previous-version".to_owned()),
            ..v1alpha1::ZookeeperClusterStatus::default()
        });
        zk.metadata.generation = Some(2);
        zk.spec.cluster_operation.reconciliation_paused = true;

        let status = build_status(&zk, vec![stateful_set(1, 1)], None);

        assert_eq!(Some(2), status.observed_generation);
        assert_eq!(
            Some("previous-version"),
            status.reconciled_by_operator_version.as_deref()
        );
    }

    #[test]
    fn status_is_unchanged_if_nothing_changed() {
        let mut zk = zk(1);
        zk.status = Some(build_status(&zk, vec![stateful_set(1, 1)], None));

        let status = build_status(&zk, vec![stateful_set(1, 1)], None);

        assert_eq!(zk.status, Some(status));
    }

    #[test]
    fn cluster_without_stateful_sets_is_not_available() {
        let status = build_status(&zk(1), vec![], None);

        assert_eq!(
            ClusterConditionStatus::False,
            condition(&status.conditions, ClusterConditionType::Available).status
        );
    }

    fn discovery_config_map(resource_version: Option<&str>) -> ConfigMap {
        ConfigMap {
            metadata: ObjectMeta {
                name: Some("simple-zookeeper".to_owned()),
                resource_version: resource_version.map(ToOwned::to_owned),
                ..ObjectMeta::default()
            },
            ..ConfigMap::default()
        }
    }

    /// The hash exists so that clients can tell when the published connection details changed, so
    /// it must follow the discovery ConfigMap's resource version.
    #[test]
    fn discovery_hash_tracks_the_resource_version() {
        let hash = discovery_hash(Some(&discovery_config_map(Some("42"))));

        assert_ne!(
            hash,
            discovery_hash(Some(&discovery_config_map(Some("43"))))
        );
        assert_eq!(
            hash,
            discovery_hash(Some(&discovery_config_map(Some("42"))))
        );

        // A ConfigMap that was never applied carries no resource version, in which case the hash
        // covers nothing and stays at the hasher's initial state.
        assert_ne!(hash, discovery_hash(Some(&discovery_config_map(None))));
    }

    /// While no discovery ConfigMap has been built yet, the hash is the same as for one that was
    /// never applied.
    #[test]
    fn discovery_hash_without_config_map_is_the_initial_hash() {
        assert_eq!(
            discovery_hash(None),
            discovery_hash(Some(&discovery_config_map(None)))
        );
    }
}
