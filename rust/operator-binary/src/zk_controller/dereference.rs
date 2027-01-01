//! The dereference step in the ZookeeperCluster controller.
//!
//! Fetches all Kubernetes objects referenced by the [`v1alpha1::ZookeeperCluster`] spec and
//! returns them in [`DereferencedObjects`]. Synchronous validation of the fetched objects
//! (image resolution, config validation, security struct assembly) happens in the
//! validate step.

use snafu::{ResultExt, Snafu};
use stackable_operator::{
    client::Client,
    crd::listener,
    k8s_openapi::api::core::v1::ConfigMap,
    kube::api::ListParams,
    kvp::consts::K8S_APP_INSTANCE_KEY,
    v2::{
        controller_utils::{get_cluster_name, get_namespace, get_uid},
        types::{
            kubernetes::{NamespaceName, Uid},
            operator::ClusterName,
        },
    },
};

use crate::{
    crd::{
        ZookeeperRole,
        authentication::{self, DereferencedAuthenticationClasses},
        role_listener_name, v1alpha1,
    },
    discovery::discovery_config_map_name,
    zk_controller::build::properties::ConfigFileName,
};

#[derive(Snafu, Debug)]
pub enum Error {
    #[snafu(display("failed to fetch authentication classes"))]
    FetchAuthenticationClasses { source: authentication::Error },

    #[snafu(display("failed to get the cluster name"))]
    GetClusterName {
        source: stackable_operator::v2::controller_utils::Error,
    },

    #[snafu(display("failed to get the cluster namespace"))]
    GetNamespace {
        source: stackable_operator::v2::controller_utils::Error,
    },

    #[snafu(display("failed to fetch the role Listener"))]
    FetchRoleListener {
        source: stackable_operator::client::Error,
    },

    #[snafu(display("failed to fetch the discovery ConfigMap {config_map}"))]
    FetchExistingDiscoveryConfigMap {
        source: stackable_operator::client::Error,
        config_map: String,
    },

    #[snafu(display("failed to list the existing role group ConfigMaps"))]
    ListExistingRoleGroupConfigMaps {
        source: stackable_operator::client::Error,
    },

    #[snafu(display("failed to get the cluster UID"))]
    GetUid {
        source: stackable_operator::v2::controller_utils::Error,
    },
}

type Result<T, E = Error> = std::result::Result<T, E>;

/// Kubernetes objects referenced from the [`v1alpha1::ZookeeperCluster`] spec, already fetched but
/// not yet validated.
pub struct DereferencedObjects {
    pub authentication_classes: DereferencedAuthenticationClasses,

    /// The role Listener as created by an earlier reconciliation, if it exists already.
    ///
    /// The discovery ConfigMap advertises the addresses that the listener operator publishes on
    /// this object, so it can only be built once the Listener exists and carries them. The
    /// controller watches Listeners, so a reconciliation is triggered as soon as that happens.
    pub maybe_role_listener: Option<listener::v1alpha1::Listener>,

    /// The discovery ConfigMap as stored by an earlier reconciliation (named by
    /// [`discovery_config_map_name`]), or `None` while none owned by this cluster is stored.
    /// The build step re-emits it while the role Listener has no usable address.
    pub existing_discovery_config_map: Option<ConfigMap>,

    /// The number of `server.<myid>` entries in the `zoo.cfg` that the running Pods were last
    /// given, or `None` while no role group ConfigMap owned by this cluster exists yet.
    ///
    /// The validate step compares it with the requested ensemble size, because the entries are a
    /// static list: a server that started with a single entry runs standalone and cannot join a
    /// larger ensemble without losing its data.
    pub existing_server_count: Option<usize>,
}

/// Fetches all Kubernetes objects referenced from the [`v1alpha1::ZookeeperCluster`] spec
/// (only considering a ConfigMap owned by this cluster).
pub async fn dereference(
    client: &Client,
    zk: &v1alpha1::ZookeeperCluster,
) -> Result<DereferencedObjects> {
    let cluster_name = get_cluster_name(zk).context(GetClusterNameSnafu)?;
    let namespace = get_namespace(zk).context(GetNamespaceSnafu)?;

    let authentication_classes = DereferencedAuthenticationClasses::fetch_references(
        client,
        &zk.spec.cluster_config.authentication,
    )
    .await
    .context(FetchAuthenticationClassesSnafu)?;

    let maybe_role_listener = fetch_role_listener(client, &cluster_name, &namespace).await?;
    let uid = get_uid(zk).context(GetUidSnafu)?;

    let discovery_config_map_name = discovery_config_map_name(&cluster_name);
    let existing_discovery_config_map = client
        .get_opt::<ConfigMap>(discovery_config_map_name.as_ref(), namespace.as_ref())
        .await
        .context(FetchExistingDiscoveryConfigMapSnafu {
            config_map: discovery_config_map_name.as_ref(),
        })?
        .filter(|config_map| is_owned_by(config_map, &uid));

    let existing_server_count =
        fetch_existing_server_count(client, &cluster_name, &namespace, &uid).await?;

    Ok(DereferencedObjects {
        authentication_classes,
        maybe_role_listener,
        existing_discovery_config_map,
        existing_server_count,
    })
}

/// Fetches the number of quorum members that the role group ConfigMaps of this cluster list.
///
/// Every role group ConfigMap lists the servers of all role groups, so they normally agree. If
/// they do not, because an earlier reconciliation stopped half way, the smallest count is
/// returned: that is the one a still-running Pod may have been started with.
async fn fetch_existing_server_count(
    client: &Client,
    cluster_name: &ClusterName,
    namespace: &NamespaceName,
    uid: &Uid,
) -> Result<Option<usize>> {
    let list_params = ListParams::default().labels(&format!(
        "{K8S_APP_INSTANCE_KEY}={cluster_name}",
        cluster_name = cluster_name.as_ref()
    ));
    let config_maps = client
        .list::<ConfigMap>(namespace.as_ref(), &list_params)
        .await
        .context(ListExistingRoleGroupConfigMapsSnafu)?;

    let zoo_cfg_key = ConfigFileName::ZooCfg.to_string();
    Ok(config_maps
        .iter()
        .filter(|config_map| is_owned_by(config_map, uid))
        .filter_map(|config_map| config_map.data.as_ref()?.get(&zoo_cfg_key))
        .map(|zoo_cfg| count_servers(zoo_cfg))
        .min())
}

/// Counts the `server.<myid>=...` entries of a `zoo.cfg`.
fn count_servers(zoo_cfg: &str) -> usize {
    zoo_cfg
        .lines()
        .filter_map(|line| line.split_once('='))
        .filter(|(key, _)| {
            key.trim()
                .strip_prefix("server.")
                .is_some_and(|myid| !myid.is_empty() && myid.bytes().all(|b| b.is_ascii_digit()))
        })
        .count()
}

async fn fetch_role_listener(
    client: &Client,
    cluster_name: &ClusterName,
    namespace: &NamespaceName,
) -> Result<Option<listener::v1alpha1::Listener>> {
    let listener_name = role_listener_name(cluster_name, &ZookeeperRole::Server);

    client
        .get_opt(listener_name.as_ref(), namespace.as_ref())
        .await
        .context(FetchRoleListenerSnafu)
}

/// Whether `config_map` is owned by the object with the given UID.
///
/// A ConfigMap of the same name left behind by a deleted cluster (e.g. after
/// `kubectl delete --cascade=orphan`) must not be re-emitted for a new cluster.
fn is_owned_by(config_map: &ConfigMap, uid: &Uid) -> bool {
    config_map
        .metadata
        .owner_references
        .iter()
        .flatten()
        .any(|owner_reference| owner_reference.uid == uid.to_string())
}

#[cfg(test)]
mod tests {
    use std::str::FromStr;

    use stackable_operator::k8s_openapi::apimachinery::pkg::apis::meta::v1::{
        ObjectMeta, OwnerReference,
    };

    use super::*;
    use crate::zk_controller::test_support::CLUSTER_UID;

    fn config_map_owned_by(owner_uids: &[&str]) -> ConfigMap {
        ConfigMap {
            metadata: ObjectMeta {
                owner_references: Some(
                    owner_uids
                        .iter()
                        .map(|uid| OwnerReference {
                            uid: (*uid).to_owned(),
                            ..OwnerReference::default()
                        })
                        .collect(),
                ),
                ..ObjectMeta::default()
            },
            ..ConfigMap::default()
        }
    }

    fn cluster_uid() -> Uid {
        Uid::from_str(CLUSTER_UID).expect("valid UID")
    }

    #[test]
    fn config_map_owned_by_this_cluster_is_considered() {
        assert!(is_owned_by(
            &config_map_owned_by(&[CLUSTER_UID]),
            &cluster_uid()
        ));
    }

    /// E.g. left behind by a deleted cluster of the same name.
    #[test]
    fn config_map_owned_by_another_object_is_ignored() {
        assert!(!is_owned_by(
            &config_map_owned_by(&["00000000-0000-0000-0000-000000000000"]),
            &cluster_uid()
        ));
    }

    #[test]
    fn config_map_without_owner_references_is_ignored() {
        assert!(!is_owned_by(&ConfigMap::default(), &cluster_uid()));
    }

    #[test]
    fn count_servers_counts_only_quorum_entries() {
        let zoo_cfg = indoc::indoc! {"
            clientPort=2282
            server.1=zk-0.zk-headless.default.svc.cluster.local\\:2888\\:3888;2282
            server.2=zk-1.zk-headless.default.svc.cluster.local\\:2888\\:3888;2282
            server.3=zk-2.zk-headless.default.svc.cluster.local\\:2888\\:3888;2282
            serverCnxnFactory=org.apache.zookeeper.server.NettyServerCnxnFactory
            server.name=not-a-quorum-entry
        "};

        assert_eq!(count_servers(zoo_cfg), 3);
    }

    #[test]
    fn count_servers_of_a_single_server_config() {
        let zoo_cfg = "server.1=zk-0.zk-headless.default.svc.cluster.local\\:2888\\:3888;2282\n";

        assert_eq!(count_servers(zoo_cfg), 1);
    }

    #[test]
    fn count_servers_without_quorum_entries() {
        assert_eq!(count_servers("tickTime=3000\n"), 0);
    }
}
