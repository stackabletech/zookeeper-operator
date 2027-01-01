//! Ensures that `Pod`s are configured and running for each [`v1alpha1::ZookeeperCluster`]
//!
//! This is the controller driver: it runs the
//! `dereference -> validate -> build -> apply -> update_status` pipeline, with each step living
//! in its own submodule.
use std::{marker::PhantomData, str::FromStr, sync::Arc};

use const_format::concatcp;
use snafu::{ResultExt, Snafu};
use stackable_operator::{
    cli::OperatorEnvironmentOptions,
    cluster_resources::ClusterResourceApplyStrategy,
    constant,
    crd::listener::v1alpha1::Listener,
    k8s_openapi::api::{
        apps::v1::StatefulSet,
        core::v1::{ConfigMap, Service, ServiceAccount},
        policy::v1::PodDisruptionBudget,
        rbac::v1::RoleBinding,
    },
    kube::{
        Resource,
        api::DynamicObject,
        core::{DeserializeGuard, error_boundary},
        runtime::controller,
    },
    logging::controller::ReconcilerError,
    shared::time::Duration,
    v2::types::operator::ControllerName,
};
use strum::{EnumDiscriminants, IntoStaticStr};

use crate::{
    ObjectRef, ZOOKEEPER_OPERATOR_NAME,
    crd::v1alpha1,
    zk_controller::{apply::Applier, update_status::update_status},
};

pub(crate) mod apply;
pub(crate) mod build;
mod dereference;
mod update_status;
pub(crate) mod validate;

pub const ZK_CONTROLLER_NAME: &str = "zookeepercluster";
pub const ZK_FULL_CONTROLLER_NAME: &str =
    concatcp!(ZK_CONTROLLER_NAME, '.', ZOOKEEPER_OPERATOR_NAME);
pub const LISTENER_VOLUME_NAME: &str = "listener";
pub const LISTENER_VOLUME_DIR: &str = "/stackable/listener";

constant!(pub(crate) CONTROLLER_NAME: ControllerName = ZK_CONTROLLER_NAME);

pub struct Ctx {
    pub client: stackable_operator::client::Client,
    pub operator_environment: OperatorEnvironmentOptions,
}

type Result<T, E = Error> = std::result::Result<T, E>;

#[derive(Snafu, Debug, EnumDiscriminants)]
#[strum_discriminants(derive(IntoStaticStr))]
pub enum Error {
    #[snafu(display("ZookeeperCluster object is invalid"))]
    InvalidZookeeperCluster {
        source: error_boundary::InvalidObject,
    },

    #[snafu(display("failed to dereference resources"))]
    Dereference { source: dereference::Error },

    #[snafu(display("failed to validate cluster"))]
    ValidateCluster { source: validate::Error },

    #[snafu(display("failed to build the Kubernetes resources"))]
    BuildResources { source: build::Error },

    #[snafu(display("failed to apply the Kubernetes resources"))]
    ApplyResources { source: apply::Error },

    #[snafu(display("failed to update the cluster status"))]
    UpdateStatus { source: update_status::Error },
}

impl ReconcilerError for Error {
    fn category(&self) -> &'static str {
        ErrorDiscriminants::from(self).into()
    }

    fn secondary_object(&self) -> Option<ObjectRef<DynamicObject>> {
        match self {
            Error::InvalidZookeeperCluster { .. } => None,
            Error::Dereference { .. } => None,
            Error::ValidateCluster { .. } => None,
            Error::BuildResources { .. } => None,
            Error::ApplyResources { .. } => None,
            Error::UpdateStatus { .. } => None,
        }
    }
}

/// Marker for prepared Kubernetes resources which are not applied yet.
pub struct Prepared;

/// Marker for applied Kubernetes resources.
pub struct Applied;

/// Every Kubernetes resource produced by the client-free [`build()`](build::build) step.
///
/// `T` is a marker that indicates if these resources are only [`Prepared`] or already [`Applied`].
/// The marker is useful e.g. to ensure that the cluster status is updated based on the applied
/// resources.
pub struct KubernetesResources<T> {
    pub stateful_sets: Vec<StatefulSet>,
    pub services: Vec<Service>,
    pub listeners: Vec<Listener>,
    pub config_maps: Vec<ConfigMap>,
    /// The discovery `ConfigMap`, kept apart from the role group `config_maps` because the cluster
    /// status carries a hash of it. `None` while none can be built or re-emitted.
    pub discovery_config_map: Option<ConfigMap>,
    pub pod_disruption_budgets: Vec<PodDisruptionBudget>,
    pub service_accounts: Vec<ServiceAccount>,
    pub role_bindings: Vec<RoleBinding>,
    pub status: PhantomData<T>,
}

pub async fn reconcile_zk(
    zk: Arc<DeserializeGuard<v1alpha1::ZookeeperCluster>>,
    ctx: Arc<Ctx>,
) -> Result<controller::Action> {
    tracing::info!("Starting reconcile");

    if zk.meta().deletion_timestamp.is_some() {
        return Ok(controller::Action::await_change());
    }

    let zk =
        zk.0.as_ref()
            .map_err(error_boundary::InvalidObject::clone)
            .context(InvalidZookeeperClusterSnafu)?;
    let client = &ctx.client;

    // dereference (client required)
    let dereferenced_objects = dereference::dereference(client, zk)
        .await
        .context(DereferenceSnafu)?;

    // validate (no client required)
    let validated_cluster =
        validate::validate(zk, &dereferenced_objects, &ctx.operator_environment)
            .context(ValidateClusterSnafu)?;

    // build (no client required)
    let resources = build::build(&validated_cluster, &client.kubernetes_cluster_info)
        .context(BuildResourcesSnafu)?;

    // apply (client required)
    let applied = Applier::new(
        client,
        &validated_cluster,
        ClusterResourceApplyStrategy::from(&validated_cluster.cluster_operation),
        &validated_cluster.object_overrides,
    )
    .apply(resources)
    .await
    .context(ApplyResourcesSnafu)?;

    // update_status (client required)
    update_status(client, zk, &applied)
        .await
        .context(UpdateStatusSnafu)?;

    Ok(controller::Action::await_change())
}

pub fn error_policy(
    _obj: Arc<DeserializeGuard<v1alpha1::ZookeeperCluster>>,
    error: &Error,
    _ctx: Arc<Ctx>,
) -> controller::Action {
    match error {
        // root object is invalid, will be requeued when modified anyway
        Error::InvalidZookeeperCluster { .. } => controller::Action::await_change(),

        // only a change of the replicas can resolve this, and that triggers a new reconciliation
        Error::ValidateCluster {
            source: validate::Error::ScaleUpFromSingleServer { .. },
        } => controller::Action::await_change(),

        _ => controller::Action::requeue(*Duration::from_secs(5)),
    }
}

/// Shared helpers for building validated test clusters from minimal YAML fixtures.
#[cfg(test)]
pub(crate) mod test_support {
    use stackable_operator::{
        cli::OperatorEnvironmentOptions, commons::networking::DomainName, crd::listener,
        k8s_openapi::api::core::v1::ConfigMap, utils::cluster_info::KubernetesClusterInfo,
    };

    use crate::{
        crd::{authentication::DereferencedAuthenticationClasses, v1alpha1},
        zk_controller::{
            dereference::DereferencedObjects,
            validate::{ValidatedCluster, validate},
        },
    };

    /// The UID that `minimal_zk` gives the fixture cluster.
    pub const CLUSTER_UID: &str = "c27b3971-ca72-42c1-80a4-abdfc1db0ddd";

    /// The expected `app.kubernetes.io/version` label value for the given product version.
    ///
    /// The `-stackable` suffix carries the operator's own version, which is `0.0.0-dev` on main
    /// but rewritten by the release process — so tests must derive it rather than hardcode it,
    /// or they fail on release branches.
    pub fn app_version_label(product_version: &str) -> String {
        format!(
            "{product_version}-stackable{}",
            crate::built_info::PKG_VERSION
        )
    }

    /// Parses a minimal `ZookeeperCluster` test fixture, defaulting `namespace`/`uid` so the
    /// validate step can build a [`ValidatedCluster`]. Test fixtures name their clusters
    /// `simple-zookeeper` — deliberately different from the product name (`zookeeper`), so tests
    /// asserting recommended labels catch swapped `name`/`instance` values.
    pub fn minimal_zk(yaml: &str) -> v1alpha1::ZookeeperCluster {
        let mut zk: v1alpha1::ZookeeperCluster =
            yaml_serde::from_str(yaml).expect("invalid test ZookeeperCluster YAML");
        zk.metadata
            .namespace
            .get_or_insert_with(|| "default".to_owned());
        zk.metadata
            .uid
            .get_or_insert_with(|| CLUSTER_UID.to_owned());
        zk
    }

    pub fn cluster_info() -> KubernetesClusterInfo {
        KubernetesClusterInfo {
            cluster_domain: DomainName::try_from("cluster.local").expect("valid domain"),
        }
    }

    pub fn operator_environment() -> OperatorEnvironmentOptions {
        OperatorEnvironmentOptions {
            operator_namespace: "stackable-operators".to_owned(),
            operator_service_name: "zookeeper-operator".to_owned(),
            image_repository: "oci.example.org".to_owned(),
        }
    }

    /// Runs the real validate step against a minimal (auth-free) fixture whose role Listener does
    /// not exist yet, returning the result so tests can assert on validation errors.
    pub fn try_validate(
        zk: &v1alpha1::ZookeeperCluster,
    ) -> Result<ValidatedCluster, super::validate::Error> {
        try_validate_with_role_listener(zk, None, None)
    }

    /// Runs the real validate step against a minimal (auth-free) fixture and the given role
    /// Listener, returning the result so tests can assert on validation errors.
    pub fn try_validate_with_role_listener(
        zk: &v1alpha1::ZookeeperCluster,
        maybe_role_listener: Option<listener::v1alpha1::Listener>,
        existing_discovery_config_map: Option<ConfigMap>,
    ) -> Result<ValidatedCluster, super::validate::Error> {
        validate(
            zk,
            &DereferencedObjects {
                authentication_classes: DereferencedAuthenticationClasses::new_for_tests(),
                maybe_role_listener,
                existing_discovery_config_map,
                existing_server_count: None,
            },
            &operator_environment(),
        )
    }

    /// Runs the real validate step against a minimal (auth-free) fixture whose role group
    /// ConfigMaps already list `existing_server_count` servers.
    pub fn try_validate_with_existing_server_count(
        zk: &v1alpha1::ZookeeperCluster,
        existing_server_count: Option<usize>,
    ) -> Result<ValidatedCluster, super::validate::Error> {
        validate(
            zk,
            &DereferencedObjects {
                authentication_classes: DereferencedAuthenticationClasses::new_for_tests(),
                maybe_role_listener: None,
                existing_discovery_config_map: None,
                existing_server_count,
            },
            &operator_environment(),
        )
    }

    /// Runs the real validate step against a minimal (auth-free) fixture.
    pub fn validated_cluster(zk: &v1alpha1::ZookeeperCluster) -> ValidatedCluster {
        try_validate(zk).expect("validate should succeed for the test fixture")
    }
}

#[cfg(test)]
mod tests {
    use std::{str::FromStr, sync::Arc};

    use stackable_operator::{
        cli::OperatorEnvironmentOptions,
        client::Client,
        k8s_openapi::api::core::v1::ConfigMap,
        kube::{Client as KubeClient, Config, runtime::controller::Action},
        v2::types::operator::RoleGroupName,
    };

    use crate::{
        crd::ZookeeperRole,
        zk_controller::{
            CONTROLLER_NAME, Ctx,
            build::resource::config_map,
            reconcile_zk,
            test_support::{cluster_info, minimal_zk, validated_cluster},
        },
    };

    #[test]
    fn test_constants() {
        // Test that dereferencing the constants does not panic.
        let _ = *CONTROLLER_NAME;
    }

    #[test]
    fn test_default_config() {
        let zookeeper_yaml = r#"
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
                replicas: 3
        "#;
        let cm = build_config_map(zookeeper_yaml).data.unwrap();
        let config = cm.get("zoo.cfg").unwrap();
        assert!(config.contains(
            "authProvider.x509=org.apache.zookeeper.server.auth.X509AuthenticationProvider"
        ));
        assert!(config.contains("ssl.hostnameVerification=true"));
        // Default value
        assert!(config.contains("ssl.quorum.hostnameVerification=true"));

        assert!(cm.contains_key("security.properties"));
    }

    #[test]
    fn test_config_overrides() {
        let zookeeper_yaml = r#"
        apiVersion: zookeeper.stackable.tech/v1alpha1
        kind: ZookeeperCluster
        metadata:
          name: simple-zookeeper
        spec:
          image:
            productVersion: "3.9.6"
          servers:
            configOverrides:
              zoo.cfg:
                foo: bar
                level: role
                hello-from-role: "true"
            roleGroups:
              default:
                configOverrides:
                  zoo.cfg:
                    foo: bar
                    level: role-group
                    ssl.quorum.hostnameVerification: "false"
                    hello-from-role-group: "true"
                replicas: 3
        "#;
        let cm = build_config_map(zookeeper_yaml).data.unwrap();
        let config = cm.get("zoo.cfg").unwrap();
        assert!(config.contains("foo=bar"));
        assert!(config.contains("level=role-group"));
        assert!(config.contains("hello-from-role=true"));
        assert!(config.contains("hello-from-role-group=true"));
        assert!(config.contains(
            "authProvider.x509=org.apache.zookeeper.server.auth.X509AuthenticationProvider"
        ));
        assert!(config.contains("ssl.hostnameVerification=true"));
        // Overwritten by configOverride
        assert!(config.contains("ssl.quorum.hostnameVerification=false"));

        assert!(cm.contains_key("security.properties"));
    }

    #[test]
    fn test_seeded_operator_defaults() {
        // These values are seeded directly by the ConfigMap builder and must stay
        // byte-identical (pinned by the kuttl snapshot
        // `tests/templates/kuttl/smoke/14-assert.yaml.j2`).
        let zookeeper_yaml = r#"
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
                replicas: 3
        "#;
        let cm = build_config_map(zookeeper_yaml).data.unwrap();

        // `security.properties` is fully operator-injected; assert it byte-for-byte.
        assert_eq!(
            cm.get("security.properties").unwrap(),
            "networkaddress.cache.negative.ttl=0\nnetworkaddress.cache.ttl=5\n"
        );

        let zoo_cfg = cm.get("zoo.cfg").unwrap();
        for expected in [
            "admin.enableServer=false",
            // new_for_tests() enables server TLS, so the secure client port is used.
            "clientPort=2282",
            "dataDir=/stackable/data",
            "initLimit=5",
            "syncLimit=2",
            "tickTime=3000",
            "metricsProvider.className=org.apache.zookeeper.metrics.prometheus.PrometheusMetricsProvider",
            "metricsProvider.httpPort=7000",
        ] {
            assert!(
                zoo_cfg.contains(expected),
                "missing {expected:?} in:\n{zoo_cfg}"
            );
        }
    }

    #[test]
    fn test_user_config_overrides_seeded_default() {
        // A value set on the typed config must win over the seeded default.
        let zookeeper_yaml = r#"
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
                replicas: 3
                config:
                  tickTime: 4000
                  initLimit: 7
        "#;
        let cm = build_config_map(zookeeper_yaml).data.unwrap();
        let zoo_cfg = cm.get("zoo.cfg").unwrap();
        assert!(zoo_cfg.contains("tickTime=4000"), "{zoo_cfg}");
        assert!(zoo_cfg.contains("initLimit=7"), "{zoo_cfg}");
        // Untouched default stays.
        assert!(zoo_cfg.contains("syncLimit=2"), "{zoo_cfg}");
    }

    #[test]
    fn test_non_tls_uses_insecure_client_port() {
        // With server TLS disabled (`serverSecretClass: null`) the insecure client port is used and
        // none of the server-TLS settings (keystore, port unification) are emitted. This exercises
        // the non-TLS branch of `ZookeeperSecurity::{client_port, config_settings}`.
        let zookeeper_yaml = r#"
        apiVersion: zookeeper.stackable.tech/v1alpha1
        kind: ZookeeperCluster
        metadata:
          name: simple-zookeeper
        spec:
          image:
            productVersion: "3.9.6"
          clusterConfig:
            tls:
              serverSecretClass: null
          servers:
            roleGroups:
              default:
                replicas: 3
        "#;
        let cm = build_config_map(zookeeper_yaml).data.unwrap();
        let zoo_cfg = cm.get("zoo.cfg").unwrap();
        assert!(zoo_cfg.contains("clientPort=2181"), "{zoo_cfg}");
        assert!(!zoo_cfg.contains("client.portUnification"), "{zoo_cfg}");
        // The server-TLS keystore line (distinct from the always-present quorum keystore).
        assert!(!zoo_cfg.contains("ssl.keyStore.location"), "{zoo_cfg}");
    }

    #[test]
    fn test_config_override_wins_over_typed_config() {
        // The typed `config` sets `syncLimit`, but a `configOverride` for the same key must win
        // (configOverrides are layered last in `zoo.cfg` precedence).
        let zookeeper_yaml = r#"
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
                replicas: 3
                config:
                  syncLimit: 9
                configOverrides:
                  zoo.cfg:
                    syncLimit: "15"
        "#;
        let cm = build_config_map(zookeeper_yaml).data.unwrap();
        let zoo_cfg = cm.get("zoo.cfg").unwrap();
        assert!(zoo_cfg.contains("syncLimit=15"), "{zoo_cfg}");
    }

    #[test]
    fn test_custom_log_config_omits_logback() {
        // Automatic logging renders `logback.xml` into the ConfigMap; a custom log ConfigMap
        // suppresses it (the `Custom` arm of `build_logback_config`).
        let automatic_yaml = r#"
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
                replicas: 3
        "#;
        let automatic = build_config_map(automatic_yaml).data.unwrap();
        assert!(automatic.contains_key("logback.xml"));

        let custom_yaml = r#"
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
                replicas: 3
                config:
                  logging:
                    containers:
                      zookeeper:
                        custom:
                          configMap: my-log-config
        "#;
        let custom = build_config_map(custom_yaml).data.unwrap();
        assert!(!custom.contains_key("logback.xml"));
    }

    #[test]
    fn test_vector_agent_adds_vector_config() {
        // Enabling the Vector agent (with the required aggregator discovery ConfigMap) adds
        // `vector.yaml` to the rolegroup ConfigMap.
        let zookeeper_yaml = r#"
        apiVersion: zookeeper.stackable.tech/v1alpha1
        kind: ZookeeperCluster
        metadata:
          name: simple-zookeeper
        spec:
          image:
            productVersion: "3.9.6"
          clusterConfig:
            vectorAggregatorConfigMapName: vector-aggregator-discovery
          servers:
            roleGroups:
              default:
                replicas: 3
                config:
                  logging:
                    enableVectorAgent: true
        "#;
        let cm = build_config_map(zookeeper_yaml).data.unwrap();
        assert!(cm.contains_key("vector.yaml"));
    }

    fn build_config_map(zookeeper_yaml: &str) -> ConfigMap {
        let zookeeper = minimal_zk(zookeeper_yaml);
        let validated_cluster = validated_cluster(&zookeeper);
        let role_group_name = RoleGroupName::from_str("default").expect("valid role group name");
        let rolegroup_config =
            &validated_cluster.role_group_configs[&ZookeeperRole::Server][&role_group_name];

        config_map::build_server_rolegroup_config_map(
            &validated_cluster,
            &cluster_info(),
            &ZookeeperRole::Server,
            &role_group_name,
            rolegroup_config,
        )
        .unwrap()
    }

    /// The client points at a closed port, so any API call would fail the reconciliation: an `Ok`
    /// proves that a cluster being deleted returns before the reconciler touches the Kubernetes
    /// API, and because the spec is invalid, before the `DeserializeGuard` is unwrapped.
    #[test]
    fn reconcile_exits_early_for_deleted_cluster() {
        let zk = yaml_serde::from_str(
            r#"
apiVersion: zookeeper.stackable.tech/v1alpha1
kind: ZookeeperCluster
metadata:
  name: zookeeper
  namespace: default
  deletionTimestamp: "2026-08-14T12:00:00Z"
spec: {}
"#,
        )
        .expect("YAML parses; the invalid spec is captured inside the DeserializeGuard");

        let action = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("current-thread tokio runtime")
            .block_on(async {
                let ctx = Arc::new(Ctx {
                    client: Client::new(
                        KubeClient::try_from(Config::new(
                            "http://127.0.0.1:1".parse().expect("valid static URI"),
                        ))
                        .expect("client from static config"),
                        None,
                        "default".to_owned(),
                        cluster_info(),
                    ),
                    operator_environment: OperatorEnvironmentOptions {
                        operator_namespace: "stackable-operators".to_owned(),
                        operator_service_name: "zookeeper-operator".to_owned(),
                        image_repository: "oci.stackable.tech/sdp".to_owned(),
                    },
                });

                reconcile_zk(Arc::new(zk), ctx).await
            })
            .expect("a deleted cluster reconciles without any API call");

        assert_eq!(action, Action::await_change());
    }
}
