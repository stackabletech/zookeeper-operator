use std::{ops::Deref, str::FromStr};

use serde::{Deserialize, Serialize};
use stackable_operator::{
    commons::{
        affinity::StackableAffinity,
        cluster_operation::ClusterOperation,
        product_image_selection::ProductImage,
        resources::{
            CpuLimitsFragment, MemoryLimitsFragment, NoRuntimeLimits, NoRuntimeLimitsFragment,
            PvcConfig, PvcConfigFragment, Resources, ResourcesFragment,
        },
    },
    config::{fragment::Fragment, merge::Merge},
    constant,
    crd::{
        ClusterRef,
        containerdebug::{default_containerdebug_config, v1alpha1::ContainerdebugConfig},
    },
    deep_merger::ObjectOverrides,
    k8s_openapi::apimachinery::pkg::api::resource::Quantity,
    kube::CustomResource,
    product_logging::{self, spec::Logging},
    role_utils::GenericRoleConfig,
    schemars::{self, JsonSchema},
    shared::time::Duration,
    status::condition::{ClusterCondition, HasStatusCondition},
    utils::cluster_info::KubernetesClusterInfo,
    v2::{
        config_overrides::KeyValueConfigOverrides,
        role_utils::{JavaCommonConfig, Role},
        types::{
            common::Port,
            kubernetes::{
                ConfigMapName, ListenerClassName, ListenerName, NamespaceName, ServiceName,
            },
            operator::{ClusterName, OperatorName, ProductName, RoleName},
        },
    },
    versioned::versioned,
};
use strum::{Display, EnumIter};

use crate::crd::{affinity::get_affinity, v1alpha1::ZookeeperServerRoleConfig};

pub mod affinity;
pub mod authentication;
pub mod security;
pub mod tls;

/// The name of the role-level [`Listener`](stackable_operator::crd::listener::v1alpha1::Listener)
/// exposing the given `zk_role`, `<cluster>-<role>`.
///
/// Lives in the `crd` module (rather than the controller build tree) because it is shared by both
/// controllers and by [`role_listener_fqdn`].
///
/// The returned ListenerName is a lowercase RFC 1035 label name (checked by a unit test).
pub fn role_listener_name(cluster_name: &ClusterName, zk_role: &ZookeeperRole) -> ListenerName {
    const _: () = assert!(
        ClusterName::MAX_LENGTH + 1 /* dash */ + RoleName::MAX_LENGTH <= ListenerName::MAX_LENGTH,
        "The string `<cluster_name>-<role_name>` must not exceed the limit of Listener names."
    );
    // Both halves are RFC 1123 labels joined by a dash, which is a valid RFC 1123 subdomain.
    let _ = ClusterName::IS_RFC_1123_SUBDOMAIN_NAME;
    let _ = RoleName::IS_RFC_1123_LABEL_NAME;

    let role_name: &RoleName = zk_role;
    ListenerName::from_str(&format!("{cluster_name}-{role_name}"))
        .expect("is a valid Listener name")
}

/// The fully-qualified domain name of the role-level
/// [`Listener`](stackable_operator::crd::listener::v1alpha1::Listener) exposing the given
/// `zk_role`, `<cluster>-<role>.<namespace>.svc.<cluster_domain>`.
pub fn role_listener_fqdn(
    cluster_name: &ClusterName,
    namespace: &NamespaceName,
    zk_role: &ZookeeperRole,
    cluster_info: &KubernetesClusterInfo,
) -> String {
    format!(
        "{role_listener_name}.{namespace}.svc.{cluster_domain}",
        role_listener_name = role_listener_name(cluster_name, zk_role),
        cluster_domain = cluster_info.cluster_domain
    )
}

pub const APP_NAME: &str = "zookeeper";
pub const ZOOKEEPER_OPERATOR_NAME: &str = "zookeeper.stackable.tech";
pub const FIELD_MANAGER: &str = "zookeeper-operator";

// The product and operator names as type-safe label values. Shared by both controllers, so they
// live here rather than in a controller module.
constant!(pub PRODUCT_NAME: ProductName = APP_NAME);
constant!(pub OPERATOR_NAME: OperatorName = ZOOKEEPER_OPERATOR_NAME);

constant!(SERVER_ROLE_NAME: RoleName = "server");

pub const ZOOKEEPER_SERVER_PORT_NAME: &str = "zk";
pub const ZOOKEEPER_LEADER_PORT_NAME: &str = "zk-leader";
pub const ZOOKEEPER_LEADER_PORT: Port = Port(2888);
pub const ZOOKEEPER_ELECTION_PORT_NAME: &str = "zk-election";
pub const ZOOKEEPER_ELECTION_PORT: Port = Port(3888);

pub const JMX_METRICS_PORT_NAME: &str = "jmx-metrics";
pub const JMX_METRICS_PORT: Port = Port(9505);
pub const METRICS_PROVIDER_HTTP_PORT_KEY: &str = "metricsProvider.httpPort";
pub const METRICS_PROVIDER_HTTP_PORT_NAME: &str = "metrics";
pub const METRICS_PROVIDER_HTTP_PORT: Port = Port(7000);

pub const STACKABLE_DATA_DIR: &str = "/stackable/data";
pub const STACKABLE_CONFIG_DIR: &str = "/stackable/config";
pub const STACKABLE_LOG_CONFIG_DIR: &str = "/stackable/log_config";
pub const STACKABLE_LOG_DIR: &str = "/stackable/log";
pub const STACKABLE_RW_CONFIG_DIR: &str = "/stackable/rwconfig";

pub const CONTAINER_IMAGE_BASE_NAME: &str = "zookeeper";

const DEFAULT_SERVER_GRACEFUL_SHUTDOWN_TIMEOUT: Duration = Duration::from_minutes_unchecked(2);
constant!(pub DEFAULT_LISTENER_CLASS: ListenerClassName = "cluster-internal");

pub type ZookeeperServerRoleType = Role<
    v1alpha1::ZookeeperConfigFragment,
    v1alpha1::ZookeeperConfigOverrides,
    ZookeeperServerRoleConfig,
    JavaCommonConfig,
>;

#[versioned(
    version(name = "v1alpha1"),
    crates(
        kube_core = "stackable_operator::kube::core",
        kube_client = "stackable_operator::kube::client",
        k8s_openapi = "stackable_operator::k8s_openapi",
        schemars = "stackable_operator::schemars",
        versioned = "stackable_operator::versioned",
    )
)]
pub mod versioned {
    /// A ZooKeeper cluster stacklet. This resource is managed by the Stackable operator for Apache ZooKeeper.
    /// Find more information on how to use it and the resources that the operator generates in the
    /// [operator documentation](DOCS_BASE_URL_PLACEHOLDER/zookeeper/).
    #[derive(Clone, CustomResource, Debug, Deserialize, JsonSchema, PartialEq, Serialize)]
    #[versioned(crd(
        doc = "A ZooKeeper cluster stacklet. This resource is managed by the Stackable operator for Apache ZooKeeper.",
        group = "zookeeper.stackable.tech",
        plural = "zookeeperclusters",
        shortname = "zk",
        status = "v1alpha1::ZookeeperClusterStatus",
        namespaced,
    ))]
    #[serde(rename_all = "camelCase")]
    pub struct ZookeeperClusterSpec {
        /// Settings that affect all roles and role groups.
        /// The settings in the `clusterConfig` are cluster wide settings that do not need to be configurable at role or role group level.
        #[serde(default = "cluster_config_default")]
        pub cluster_config: ZookeeperClusterConfig,

        // no doc - it's in the struct.
        #[serde(default)]
        pub cluster_operation: ClusterOperation,

        // no doc - it's in the struct.
        #[serde(default)]
        pub object_overrides: ObjectOverrides,

        // no doc - it's in the struct.
        pub image: ProductImage,

        // no doc - it's in the struct.
        pub servers: ZookeeperServerRoleType,
    }

    #[derive(Clone, Debug, Deserialize, JsonSchema, PartialEq, Serialize)]
    #[serde(rename_all = "camelCase")]
    pub struct ZookeeperServerRoleConfig {
        #[serde(flatten)]
        pub common: GenericRoleConfig,

        /// This field controls which [ListenerClass](DOCS_BASE_URL_PLACEHOLDER/listener-operator/listenerclass.html) is used to expose the ZooKeeper servers.
        #[serde(default = "default_listener_class")]
        pub listener_class: ListenerClassName,
    }

    #[derive(Clone, Deserialize, Debug, Eq, JsonSchema, PartialEq, Serialize)]
    #[serde(rename_all = "camelCase")]
    pub struct ZookeeperClusterConfig {
        /// Authentication settings for ZooKeeper like mTLS authentication.
        /// Read more in the [authentication usage guide](DOCS_BASE_URL_PLACEHOLDER/zookeeper/usage_guide/authentication).
        #[serde(default)]
        pub authentication: Vec<authentication::v1alpha1::ZookeeperAuthentication>,

        /// Name of the Vector aggregator [discovery ConfigMap](DOCS_BASE_URL_PLACEHOLDER/concepts/service_discovery).
        /// It must contain the key `ADDRESS` with the address of the Vector aggregator.
        /// Follow the [logging tutorial](DOCS_BASE_URL_PLACEHOLDER/tutorials/logging-vector-aggregator)
        /// to learn how to configure log aggregation with Vector.
        #[serde(skip_serializing_if = "Option::is_none")]
        pub vector_aggregator_config_map_name: Option<ConfigMapName>,

        /// TLS encryption settings for ZooKeeper (server, quorum).
        /// Read more in the [encryption usage guide](DOCS_BASE_URL_PLACEHOLDER/zookeeper/usage_guide/encryption).
        #[serde(
            default = "tls::default_zookeeper_tls",
            skip_serializing_if = "Option::is_none"
        )]
        pub tls: Option<tls::v1alpha1::ZookeeperTls>,
    }

    #[derive(Clone, Debug, Fragment, JsonSchema, PartialEq)]
    #[fragment_attrs(
        derive(
            Clone,
            Debug,
            Default,
            Deserialize,
            Merge,
            JsonSchema,
            PartialEq,
            Serialize
        ),
        serde(rename_all = "camelCase")
    )]
    pub struct ZookeeperConfig {
        pub init_limit: Option<u32>,
        pub sync_limit: Option<u32>,
        pub tick_time: Option<u32>,
        pub myid_offset: u16,

        #[fragment_attrs(serde(default))]
        pub resources: Resources<ZookeeperStorageConfig, NoRuntimeLimits>,

        #[fragment_attrs(serde(default))]
        pub logging: Logging<Container>,

        #[fragment_attrs(serde(default))]
        pub affinity: StackableAffinity,

        #[fragment_attrs(serde(default))]
        pub containerdebug: ContainerdebugConfig,

        /// Time period Pods have to gracefully shut down, e.g. `30m`, `1h` or `2d`. Consult the operator documentation for details.
        #[fragment_attrs(serde(default))]
        pub graceful_shutdown_timeout: Option<Duration>,

        /// Request secret (currently only autoTls certificates) lifetime from the secret operator, e.g. `7d`, or `30d`.
        /// This can be shortened by the `maxCertificateLifetime` setting on the SecretClass issuing the TLS certificate.
        #[fragment_attrs(serde(default))]
        pub requested_secret_lifetime: Option<Duration>,
    }

    #[derive(Clone, Debug, Default, JsonSchema, PartialEq, Fragment)]
    #[fragment_attrs(
        derive(
            Clone,
            Debug,
            Default,
            Deserialize,
            Merge,
            JsonSchema,
            PartialEq,
            Serialize
        ),
        serde(rename_all = "camelCase")
    )]
    pub struct ZookeeperStorageConfig {
        #[fragment_attrs(serde(default))]
        pub data: PvcConfig,
    }

    #[derive(
        Clone,
        Debug,
        Deserialize,
        Display,
        Eq,
        EnumIter,
        JsonSchema,
        Ord,
        PartialEq,
        PartialOrd,
        Serialize,
    )]
    #[serde(rename_all = "camelCase")]
    pub enum Container {
        Prepare,
        Vector,
        Zookeeper,
    }

    #[derive(Clone, Debug, Default, Deserialize, Merge, JsonSchema, PartialEq, Serialize)]
    pub struct ZookeeperConfigOverrides {
        #[serde(default, rename = "zoo.cfg")]
        pub zoo_cfg: KeyValueConfigOverrides,

        #[serde(default, rename = "security.properties")]
        pub security_properties: KeyValueConfigOverrides,
    }

    #[derive(Clone, Default, Debug, Deserialize, Eq, JsonSchema, PartialEq, Serialize)]
    #[serde(rename_all = "camelCase")]
    pub struct ZookeeperClusterStatus {
        /// An opaque value that changes every time a discovery detail does
        #[serde(default, skip_serializing_if = "Option::is_none")]
        pub discovery_hash: Option<String>,
        #[serde(default)]
        pub conditions: Vec<ClusterCondition>,

        /// The `metadata.generation` which was last reconciled successfully. If it is lower than
        /// the current one, then the current spec is not applied, either because the operator has
        /// not processed it yet or because the reconciliation failed. Errors are published as
        /// Events.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        pub observed_generation: Option<i64>,

        /// The version of the operator which last reconciled the cluster successfully. After an
        /// operator upgrade, it is the previous version until the new operator has reconciled the
        /// cluster.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        pub reconciled_by_operator_version: Option<String>,
    }

    /// A claim for a single ZooKeeper ZNode tree (filesystem node).
    ///
    /// A ConfigMap will automatically be created with the same name, containing the connection string in the field `ZOOKEEPER`.
    /// Each ZookeeperZnode gets an isolated ZNode chroot, which the `ZOOKEEPER` automatically contains.
    /// All data inside of this chroot will be deleted when the corresponding `ZookeeperZnode` is.
    ///
    /// `ZookeeperZnode` is *not* designed to manage the contents of this ZNode. Instead, it should be used to create a chroot
    /// for an installation of an application to work inside. Initializing the contents is the responsibility of the application.
    ///
    /// You can learn more about this in the
    /// [Isolating clients with ZNodes usage guide](DOCS_BASE_URL_PLACEHOLDER/zookeeper/usage_guide/isolating_clients_with_znodes).
    #[derive(Clone, CustomResource, Debug, Deserialize, JsonSchema, PartialEq, Serialize)]
    #[versioned(crd(
        doc = "A claim for a single ZooKeeper ZNode tree (filesystem node).",
        group = "zookeeper.stackable.tech",
        plural = "zookeeperznodes",
        shortname = "zno",
        shortname = "znode",
        status = "v1alpha1::ZookeeperZnodeStatus",
        namespaced,
    ))]
    #[serde(rename_all = "camelCase")]
    pub struct ZookeeperZnodeSpec {
        /// The reference to the ZookeeperCluster that this ZNode belongs to.
        #[serde(default)]
        pub cluster_ref: ClusterRef<ZookeeperCluster>,

        // no doc - it's in the struct.
        #[serde(default)]
        pub object_overrides: ObjectOverrides,
    }

    #[derive(Clone, Default, Debug, Deserialize, Eq, JsonSchema, PartialEq, Serialize)]
    #[serde(rename_all = "camelCase")]
    pub struct ZookeeperZnodeStatus {
        /// The absolute ZNode allocated to the ZookeeperZnode. This will typically be set by the operator.
        ///
        /// This can be set explicitly by an administrator, such as when restoring from a backup.
        pub znode_path: Option<String>,
    }
}

#[derive(Clone, Debug, Eq, EnumIter, Hash, Ord, PartialEq, PartialOrd)]
pub enum ZookeeperRole {
    Server,
}

impl Deref for ZookeeperRole {
    type Target = RoleName;

    fn deref(&self) -> &Self::Target {
        match self {
            ZookeeperRole::Server => &SERVER_ROLE_NAME,
        }
    }
}

impl ZookeeperRole {
    /// The type-safe name of this role, e.g. to build [`ResourceNames`][rn].
    ///
    /// [rn]: stackable_operator::v2::role_group_utils::ResourceNames
    pub fn role_name(&self) -> RoleName {
        RoleName::clone(self)
    }
}

/// Reference to a single `Pod` that is a component of a [`v1alpha1::ZookeeperCluster`]
///
/// Used for service discovery.
pub struct ZookeeperPodRef {
    pub namespace: NamespaceName,
    pub role_group_headless_service_name: ServiceName,
    pub pod_name: String,
    pub zookeeper_myid: u16,
}

fn cluster_config_default() -> v1alpha1::ZookeeperClusterConfig {
    v1alpha1::ZookeeperClusterConfig {
        authentication: vec![],
        vector_aggregator_config_map_name: None,
        tls: tls::default_zookeeper_tls(),
    }
}

pub(crate) fn default_listener_class() -> ListenerClassName {
    DEFAULT_LISTENER_CLASS.clone()
}

impl Default for ZookeeperServerRoleConfig {
    fn default() -> Self {
        Self {
            listener_class: default_listener_class(),
            common: Default::default(),
        }
    }
}

impl v1alpha1::ZookeeperConfig {
    pub const DATA_DIR: &'static str = "dataDir";
    const DEFAULT_SECRET_LIFETIME: Duration = Duration::from_days_unchecked(1);
    pub const INIT_LIMIT: &'static str = "initLimit";
    pub const MYID_OFFSET: &'static str = "MYID_OFFSET";
    pub const SYNC_LIMIT: &'static str = "syncLimit";
    pub const TICK_TIME: &'static str = "tickTime";

    pub(crate) fn default_server_config(
        cluster_name: &ClusterName,
        role: &ZookeeperRole,
    ) -> v1alpha1::ZookeeperConfigFragment {
        v1alpha1::ZookeeperConfigFragment {
            init_limit: None,
            sync_limit: None,
            tick_time: None,
            myid_offset: Some(1),
            resources: ResourcesFragment {
                cpu: CpuLimitsFragment {
                    min: Some(Quantity("200m".to_owned())),
                    max: Some(Quantity("800m".to_owned())),
                },
                memory: MemoryLimitsFragment {
                    limit: Some(Quantity("512Mi".to_owned())),
                    runtime_limits: NoRuntimeLimitsFragment {},
                },
                storage: v1alpha1::ZookeeperStorageConfigFragment {
                    data: PvcConfigFragment {
                        capacity: Some(Quantity("1Gi".to_owned())),
                        storage_class: None,
                        selectors: None,
                    },
                },
            },
            logging: product_logging::spec::default_logging(),
            affinity: get_affinity(cluster_name, role),
            containerdebug: default_containerdebug_config(),
            graceful_shutdown_timeout: Some(DEFAULT_SERVER_GRACEFUL_SHUTDOWN_TIMEOUT),
            requested_secret_lifetime: Some(Self::DEFAULT_SECRET_LIFETIME),
        }
    }
}

impl HasStatusCondition for v1alpha1::ZookeeperCluster {
    fn conditions(&self) -> Vec<ClusterCondition> {
        match &self.status {
            Some(status) => status.conditions.clone(),
            None => vec![],
        }
    }
}

impl ZookeeperPodRef {
    pub fn internal_fqdn(&self, cluster_info: &KubernetesClusterInfo) -> String {
        format!(
            "{pod_name}.{service_name}.{namespace}.svc.{cluster_domain}",
            pod_name = self.pod_name,
            service_name = self.role_group_headless_service_name,
            namespace = self.namespace,
            cluster_domain = cluster_info.cluster_domain
        )
    }
}

impl v1alpha1::ZookeeperCluster {
    /// Returns the given role (the `servers` role is required by the CRD).
    pub fn role(&self, role_variant: &ZookeeperRole) -> &ZookeeperServerRoleType {
        match role_variant {
            ZookeeperRole::Server => &self.spec.servers,
        }
    }

    pub fn role_config(&self, role: &ZookeeperRole) -> &ZookeeperServerRoleConfig {
        match role {
            ZookeeperRole::Server => &self.spec.servers.role_config,
        }
    }
}

#[cfg(test)]
mod tests {
    use stackable_operator::{
        commons::networking::DomainName, versioned::test_utils::RoundtripTestData,
    };
    use strum::IntoEnumIterator;

    use super::*;

    #[test]
    fn test_constants() {
        // Test that dereferencing the constants does not panic.
        let _ = *PRODUCT_NAME;
        let _ = *OPERATOR_NAME;
        let _ = *SERVER_ROLE_NAME;
        let _ = *DEFAULT_LISTENER_CLASS;
    }

    #[test]
    fn role_listener_fqdn_joins_name_namespace_and_cluster_domain() {
        let cluster_name = ClusterName::from_str("simple-zookeeper").expect("valid cluster name");
        let namespace = NamespaceName::from_str("default").expect("valid namespace");
        let cluster_info = KubernetesClusterInfo {
            cluster_domain: DomainName::from_str("cluster.local").expect("valid domain"),
        };

        assert_eq!(
            role_listener_fqdn(
                &cluster_name,
                &namespace,
                &ZookeeperRole::Server,
                &cluster_info
            ),
            "simple-zookeeper-server.default.svc.cluster.local"
        );
    }

    fn get_server_secret_class(zk: &v1alpha1::ZookeeperCluster) -> Option<&str> {
        zk.spec
            .cluster_config
            .tls
            .as_ref()
            .and_then(|tls| tls.server_secret_class.as_ref())
            .map(AsRef::as_ref)
    }

    fn get_quorum_secret_class(zk: &v1alpha1::ZookeeperCluster) -> &str {
        zk.spec
            .cluster_config
            .tls
            .as_ref()
            .unwrap()
            .quorum_secret_class
            .as_ref()
    }

    #[test]
    fn test_client_tls() {
        let input = r#"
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
        "#;
        let zookeeper: v1alpha1::ZookeeperCluster =
            yaml_serde::from_str(input).expect("illegal test input");
        assert_eq!(
            get_server_secret_class(&zookeeper),
            tls::server_tls_default().as_ref().map(AsRef::as_ref)
        );
        assert_eq!(
            get_quorum_secret_class(&zookeeper),
            tls::quorum_tls_default().as_ref()
        );

        let input = r#"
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
          clusterConfig:
            tls:
              serverSecretClass: simple-zookeeper-client-tls
        "#;
        let zookeeper: v1alpha1::ZookeeperCluster =
            yaml_serde::from_str(input).expect("illegal test input");

        assert_eq!(
            get_server_secret_class(&zookeeper),
            Some("simple-zookeeper-client-tls")
        );
        assert_eq!(
            get_quorum_secret_class(&zookeeper),
            tls::quorum_tls_default().as_ref()
        );

        let input = r#"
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
          clusterConfig:
            tls:
              serverSecretClass: null
        "#;
        let zookeeper: v1alpha1::ZookeeperCluster =
            yaml_serde::from_str(input).expect("illegal test input");
        assert_eq!(get_server_secret_class(&zookeeper), None);
        assert_eq!(
            get_quorum_secret_class(&zookeeper),
            tls::quorum_tls_default().as_ref()
        );

        let input = r#"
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
          clusterConfig:
            tls:
              quorumSecretClass: simple-zookeeper-quorum-tls
        "#;
        let zookeeper: v1alpha1::ZookeeperCluster =
            yaml_serde::from_str(input).expect("illegal test input");
        assert_eq!(
            get_server_secret_class(&zookeeper),
            tls::server_tls_default().as_ref().map(AsRef::as_ref)
        );
        assert_eq!(
            get_quorum_secret_class(&zookeeper),
            "simple-zookeeper-quorum-tls"
        );
    }

    #[test]
    fn test_quorum_tls() {
        let input = r#"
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
        "#;
        let zookeeper: v1alpha1::ZookeeperCluster =
            yaml_serde::from_str(input).expect("illegal test input");

        assert_eq!(
            get_server_secret_class(&zookeeper),
            tls::server_tls_default().as_ref().map(AsRef::as_ref)
        );
        assert_eq!(
            get_quorum_secret_class(&zookeeper),
            tls::quorum_tls_default().as_ref()
        );

        let input = r#"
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
          clusterConfig:
            tls:
              quorumSecretClass: simple-zookeeper-quorum-tls
        "#;
        let zookeeper: v1alpha1::ZookeeperCluster =
            yaml_serde::from_str(input).expect("illegal test input");
        assert_eq!(
            get_server_secret_class(&zookeeper),
            tls::server_tls_default().as_ref().map(AsRef::as_ref)
        );
        assert_eq!(
            get_quorum_secret_class(&zookeeper),
            "simple-zookeeper-quorum-tls"
        );

        let input = r#"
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
          clusterConfig:
            tls:
              serverSecretClass: simple-zookeeper-server-tls
        "#;
        let zookeeper: v1alpha1::ZookeeperCluster =
            yaml_serde::from_str(input).expect("illegal test input");
        assert_eq!(
            get_server_secret_class(&zookeeper),
            Some("simple-zookeeper-server-tls")
        );
        assert_eq!(
            get_quorum_secret_class(&zookeeper),
            tls::quorum_tls_default().as_ref()
        );
    }

    impl RoundtripTestData for v1alpha1::ZookeeperClusterSpec {
        fn roundtrip_test_data() -> Vec<Self> {
            stackable_operator::utils::yaml_from_str_singleton_map(indoc::indoc! {r#"
              - image:
                  productVersion: 1.2.3
                  pullPolicy: IfNotPresent
                clusterOperation:
                  reconciliationPaused: false
                  stopped: true
                clusterConfig:
                  authentication:
                    - authenticationClass: my-auth-class
                  tls:
                    quorumSecretClass: null
                    serverSecretClass: tls
                  vectorAggregatorConfigMapName: vector-aggregator-discovery
                servers:
                  envOverrides:
                    COMMON_VAR: role-value
                    ROLE_VAR: role-value
                  config:
                    logging:
                      enableVectorAgent: true
                    requestedSecretLifetime: 7d
                    gracefulShutdownTimeout: 30s
                    initLimit: 5
                    syncLimit: 2
                    tickTime: 2000
                    myidOffset: 1
                  configOverrides:
                    zoo.cfg:
                      maxClientCnxns: "60"
                  roleConfig:
                    listenerClass: cluster-internal
                  roleGroups:
                    default:
                      replicas: 1
                      configOverrides:
                        zoo.cfg:
                          maxClientCnxns: "120"
                      envOverrides:
                        COMMON_VAR: group-value
                        GROUP_VAR: group-value
        "#})
            .expect("Failed to parse ZookeeperClusterSpec YAML")
        }
    }

    impl RoundtripTestData for v1alpha1::ZookeeperZnodeSpec {
        fn roundtrip_test_data() -> Vec<Self> {
            stackable_operator::utils::yaml_from_str_singleton_map(indoc::indoc! {"
              - clusterRef:
                  name: test-zk
                  namespace: default
        "})
            .expect("Failed to parse ZookeeperZnodeSpec YAML")
        }
    }

    #[test]
    fn role_listener_name_is_rfc_1035_label_name() {
        // Every ClusterName is a valid RFC 1035 label name, so we use just some string with maximum
        // length.
        let _ = ClusterName::IS_RFC_1035_LABEL_NAME;
        let cluster_name = ClusterName::from_str_unsafe(&"a".repeat(ClusterName::MAX_LENGTH));

        for role in ZookeeperRole::iter() {
            let role_listener_name = role_listener_name(&cluster_name, &role);
            assert!(
                stackable_operator::validation::is_lowercase_rfc_1035_label(
                    role_listener_name.as_ref()
                )
                .is_ok()
            );
        }
    }
}
