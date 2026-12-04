//! Reconciles state for ZooKeeper znodes between Kubernetes [`v1alpha1::ZookeeperZnode`] objects and the ZooKeeper cluster
//!
//! See [`v1alpha1::ZookeeperZnode`] for more details.
//!
//! This is the controller driver: it runs the `dereference -> validate -> build -> apply`
//! pipeline, with each step living in its own submodule. There is no update_status step, because
//! the only status the ZookeeperZnode carries (the znode path) is written before the finalizer
//! runs.
use std::{borrow::Cow, convert::Infallible, str::FromStr, sync::Arc};

use const_format::concatcp;
use snafu::{ResultExt, Snafu};
use stackable_operator::{
    cli::OperatorEnvironmentOptions,
    cluster_resources::ClusterResourceApplyStrategy,
    constant,
    k8s_openapi::api::core::v1::ConfigMap,
    kube::{
        Resource,
        api::ObjectMeta,
        core::{DeserializeGuard, DynamicObject, error_boundary},
        runtime::{
            controller,
            events::{Event, EventType, Recorder},
            finalizer,
            reflector::ObjectRef,
        },
    },
    logging::controller::ReconcilerError,
    shared::time::Duration,
    utils::cluster_info::KubernetesClusterInfo,
    v2::types::{
        kubernetes::NamespaceName,
        operator::{ClusterName, ControllerName},
    },
};
use strum::{EnumDiscriminants, IntoStaticStr};
use tracing::{debug, info, warn};

use crate::{
    ZOOKEEPER_OPERATOR_NAME,
    crd::{ZookeeperRole, role_listener_fqdn, security::ZookeeperSecurity, v1alpha1},
    znode_controller::apply::{Applier, ensure_znode_exists},
};

pub(crate) mod apply;
pub(crate) mod build;
mod dereference;
pub(crate) mod validate;

pub const ZNODE_CONTROLLER_NAME: &str = "znode";
pub const ZNODE_FULL_CONTROLLER_NAME: &str =
    concatcp!(ZNODE_CONTROLLER_NAME, '.', ZOOKEEPER_OPERATOR_NAME);

constant!(pub(crate) CONTROLLER_NAME: ControllerName = ZNODE_CONTROLLER_NAME);

pub struct Ctx {
    pub client: stackable_operator::client::Client,
    pub operator_environment: OperatorEnvironmentOptions,
    pub event_recorder: Arc<Recorder>,
}

#[derive(Snafu, Debug, EnumDiscriminants)]
#[strum_discriminants(derive(IntoStaticStr))]
#[allow(clippy::enum_variant_names)]
pub enum Error {
    #[snafu(display("ZookeeperZnode object is invalid"))]
    InvalidZookeeperZnode {
        source: error_boundary::InvalidObject,
    },

    #[snafu(display("failed to dereference resources"))]
    Dereference { source: dereference::Error },

    #[snafu(display("failed to validate cluster"))]
    ValidateCluster { source: validate::Error },

    #[snafu(display(
        "object is missing metadata that should be created by the Kubernetes cluster",
    ))]
    ObjectMissingMetadata,

    #[snafu(display("failed to ensure that ZNode {znode_path:?} is missing from {zk:?}"))]
    EnsureZnodeMissing {
        source: znode_mgmt::Error,
        zk: ObjectRef<v1alpha1::ZookeeperCluster>,
        znode_path: String,
    },

    #[snafu(display("failed to build the Kubernetes resources"))]
    BuildResources { source: build::Error },

    #[snafu(display("failed to apply the Kubernetes resources"))]
    ApplyResources { source: apply::Error },

    #[snafu(display("failed to update status"))]
    ApplyStatus {
        source: stackable_operator::client::Error,
    },

    #[snafu(display("error managing finalizer"))]
    Finalizer {
        source: finalizer::Error<Infallible>,
    },
}
type Result<T, E = Error> = std::result::Result<T, E>;

impl Error {
    /// Whether the reconcile left an abandoned ZooKeeper session behind.
    ///
    /// Both the apply and the cleanup step talk to the ensemble, so either error can carry one.
    fn abandoned_zookeeper_session(&self) -> bool {
        let zookeeper_error = match self {
            Error::EnsureZnodeMissing { source, .. } => source,
            Error::ApplyResources {
                source: apply::Error::EnsureZnode { source, .. },
            } => source,
            _ => return false,
        };
        zookeeper_error.abandoned_session()
    }

    fn extract_finalizer_err(err: finalizer::Error<Self>) -> Self {
        match err {
            finalizer::Error::ApplyFailed(source) => source,
            finalizer::Error::CleanupFailed(source) => source,
            finalizer::Error::AddFinalizer(source) => Error::Finalizer {
                source: finalizer::Error::AddFinalizer(source),
            },
            finalizer::Error::RemoveFinalizer(source) => Error::Finalizer {
                source: finalizer::Error::RemoveFinalizer(source),
            },
            finalizer::Error::UnnamedObject => Error::Finalizer {
                source: finalizer::Error::UnnamedObject,
            },
            finalizer::Error::InvalidFinalizer => Error::Finalizer {
                source: finalizer::Error::InvalidFinalizer,
            },
        }
    }
}

impl ReconcilerError for Error {
    fn category(&self) -> &'static str {
        ErrorDiscriminants::from(self).into()
    }

    fn secondary_object(&self) -> Option<ObjectRef<DynamicObject>> {
        match self {
            Error::InvalidZookeeperZnode { .. } => None,
            Error::Dereference { .. } => None,
            Error::ValidateCluster { .. } => None,
            Error::ObjectMissingMetadata => None,
            Error::EnsureZnodeMissing { zk, .. } => Some(zk.clone().erase()),
            Error::BuildResources { .. } => None,
            Error::ApplyResources { .. } => None,
            Error::ApplyStatus { .. } => None,
            Error::Finalizer { .. } => None,
        }
    }
}

/// Every Kubernetes resource produced by the client-free [`build()`](build::build) step.
///
/// The znode path inside the ZooKeeper ensemble is not a Kubernetes object, so it is absent here
/// and created by the apply step instead.
pub struct KubernetesResources {
    pub discovery_config_maps: Vec<ConfigMap>,
}

pub async fn reconcile_znode(
    znode: Arc<DeserializeGuard<v1alpha1::ZookeeperZnode>>,
    ctx: Arc<Ctx>,
) -> Result<controller::Action> {
    tracing::info!("Starting reconcile");
    let znode = znode
        .0
        .as_ref()
        .map_err(error_boundary::InvalidObject::clone)
        .context(InvalidZookeeperZnodeSnafu)?;
    let (ns, uid) = if let ObjectMeta {
        namespace: Some(ns),
        uid: Some(uid),
        ..
    } = &znode.metadata
    {
        (ns.clone(), uid)
    } else {
        return ObjectMissingMetadataSnafu.fail();
    };
    let client = &ctx.client;

    // dereference (client required)
    // Capturing the Result here (rather than the inner value) is intentional as ZkDoesNotExist will be handled explicitly below
    let dereferenced_objects = dereference::dereference(client, znode).await;
    let mut default_status_updates: Option<v1alpha1::ZookeeperZnodeStatus> = None;
    // The znode path is stored in the status rather than the spec, so overriding it needs the
    // RBAC permission to write the `zookeeperznodes/status` subresource. Whoever holds that
    // permission can point the path at any znode, so the cleanup step never deletes an
    // overridden path (see `CleanupPlan`).
    let znode_path = match znode.status.as_ref().and_then(|s| s.znode_path.as_deref()) {
        Some(znode_path) => {
            debug!(znode.path = znode_path, "Using configured znode path");
            Cow::Borrowed(znode_path)
        }
        None => {
            // Default to the uid (managed by k8s itself) rather than the object name, to ensure that malicious users can't trick the controller
            // into letting them take over a znode owned by someone else
            let znode_path = DerivedZnodePath::from_uid(uid).into_string();
            info!(
                znode.path = znode_path,
                "No znode path set, setting to default"
            );
            default_status_updates
                .get_or_insert_with(Default::default)
                .znode_path = Some(znode_path.clone());
            Cow::Owned(znode_path)
        }
    };

    if let Some(status) = default_status_updates {
        info!("Writing default configuration to status");
        ctx.client
            .merge_patch_status(znode, &status)
            .await
            .context(ApplyStatusSnafu)?;
    }

    finalizer(
        &client.get_api::<v1alpha1::ZookeeperZnode>(&ns),
        &format!("{ZOOKEEPER_OPERATOR_NAME}/znode"),
        Arc::new(znode.clone()),
        |ev| async {
            match ev {
                finalizer::Event::Apply(znode) => {
                    let dereferenced = dereferenced_objects.context(DereferenceSnafu)?;
                    let validated_znode =
                        validate::validate(&znode, &dereferenced, &ctx.operator_environment)
                            .context(ValidateClusterSnafu)?;
                    reconcile_apply(client, &validated_znode, &dereferenced, &znode_path).await
                }
                finalizer::Event::Cleanup(znode) => {
                    let dereferenced = match dereferenced_objects {
                        Ok(d) => d,
                        Err(dereference::Error::ZkDoesNotExist { zk, .. }) => {
                            tracing::info!(%zk, "Tried to clean up ZookeeperZnode bound to a ZookeeperCluster that does not exist, assuming it is already gone");
                            return Ok(controller::Action::await_change());
                        }
                        Err(e) => return Err(e).context(DereferenceSnafu),
                    };
                    // Cleanup only needs ZookeeperSecurity to talk to the cluster; skip the
                    // apply-time image resolution in `validate` so a bad image spec can't
                    // block finalizer removal.
                    let zookeeper_security = ZookeeperSecurity::new(
                        &dereferenced.zk,
                        dereferenced.authentication_classes.clone(),
                    );
                    let cleanup_plan = CleanupPlan::new(uid, &znode_path);
                    if let Some(kept_znode_path) = cleanup_plan.keep {
                        publish_kept_znode_event(&ctx.event_recorder, &znode, kept_znode_path)
                            .await;
                    }
                    reconcile_cleanup(
                        client,
                        &dereferenced,
                        &zookeeper_security,
                        &cleanup_plan.delete,
                    )
                    .await
                }
            }
        },
    )
    .await
    .map_err(Error::extract_finalizer_err)
}

/// The znode path that the controller derives for a ZookeeperZnode from its uid.
///
/// Kubernetes assigns the uid, so nobody can choose it to name a znode that belongs to someone
/// else. This is the only kind of path that [`reconcile_cleanup`] accepts, so a path taken from
/// `status.znodePath` cannot be deleted by mistake: anyone who may write the status subresource
/// could otherwise make the operator delete any znode in the referenced ensemble.
///
/// Construct it only through [`DerivedZnodePath::from_uid`], never through the tuple field.
#[derive(Debug, Eq, PartialEq)]
struct DerivedZnodePath(String);

impl DerivedZnodePath {
    fn from_uid(uid: &str) -> Self {
        Self(format!("/znode-{uid}"))
    }

    fn as_str(&self) -> &str {
        &self.0
    }

    fn into_string(self) -> String {
        self.0
    }
}

/// What the cleanup step does with the znodes of a ZookeeperZnode that is being deleted.
#[derive(Debug, Eq, PartialEq)]
struct CleanupPlan<'a> {
    /// The znode that is deleted recursively.
    delete: DerivedZnodePath,

    /// The znode set through `status.znodePath`, if it differs from the derived one.
    ///
    /// The override exists to adopt existing data, such as a restored backup, so this znode is
    /// kept in ZooKeeper.
    keep: Option<&'a str>,
}

impl<'a> CleanupPlan<'a> {
    fn new(uid: &str, znode_path: &'a str) -> Self {
        let delete = DerivedZnodePath::from_uid(uid);
        let keep = (znode_path != delete.as_str()).then_some(znode_path);
        Self { delete, keep }
    }
}

/// Tells the owner of `znode` that its overridden znode is kept in ZooKeeper.
///
/// A failure to publish is only logged, so that it cannot block the removal of the finalizer.
async fn publish_kept_znode_event(
    recorder: &Recorder,
    znode: &v1alpha1::ZookeeperZnode,
    kept_znode_path: &str,
) {
    let event = Event {
        type_: EventType::Warning,
        reason: "ZnodeKept".to_owned(),
        note: Some(format!(
            "Kept the ZNode {kept_znode_path:?} in ZooKeeper, because it was set through \
             status.znodePath. Delete it manually if it is no longer needed."
        )),
        action: "Cleanup".to_owned(),
        secondary: None,
    };
    if let Err(error) = recorder.publish(&event, &znode.object_ref(&())).await {
        warn!(
            %error,
            znode.path = kept_znode_path,
            "Failed to publish the event about the kept ZNode"
        );
    }
}

async fn reconcile_apply(
    client: &stackable_operator::client::Client,
    validated_znode: &validate::ValidatedZnode,
    dereferenced: &dereference::DereferencedObjects,
    znode_path: &str,
) -> Result<controller::Action> {
    // The znode must exist in the ZooKeeper ensemble before the discovery ConfigMap advertises it.
    ensure_znode_exists(
        &zk_mgmt_addr(
            &dereferenced.zk_name,
            &dereferenced.zk_namespace,
            &validated_znode.zookeeper_security,
            &client.kubernetes_cluster_info,
        ),
        znode_path,
    )
    .await
    .context(ApplyResourcesSnafu)?;

    // build (no client required)
    let resources = build::build(validated_znode, znode_path).context(BuildResourcesSnafu)?;

    // apply (client required)
    Applier::new(
        client,
        validated_znode,
        ClusterResourceApplyStrategy::from(&validated_znode.cluster_operation),
        &validated_znode.object_overrides,
    )
    .apply(resources)
    .await
    .context(ApplyResourcesSnafu)?;

    Ok(controller::Action::await_change())
}

async fn reconcile_cleanup(
    client: &stackable_operator::client::Client,
    dereferenced: &dereference::DereferencedObjects,
    zookeeper_security: &ZookeeperSecurity,
    znode_path: &DerivedZnodePath,
) -> Result<controller::Action> {
    // Clean up znode from the ZooKeeper cluster before letting Kubernetes delete the object
    znode_mgmt::ensure_znode_missing(
        &zk_mgmt_addr(
            &dereferenced.zk_name,
            &dereferenced.zk_namespace,
            zookeeper_security,
            &client.kubernetes_cluster_info,
        ),
        znode_path.as_str(),
    )
    .await
    .with_context(|_| EnsureZnodeMissingSnafu {
        zk: ObjectRef::from_obj(&dereferenced.zk),
        znode_path: znode_path.as_str(),
    })?;
    // No need to delete the ConfigMap, since that has an OwnerReference on the ZookeeperZnode object
    Ok(controller::Action::await_change())
}

/// Get the ZooKeeper management host:port for the operator to manage the ZooKeeper cluster.
///
/// This uses the _Server_ Role [Listener] address because it covers ZooKeeper replicas across all
/// RoleGroups.
/// This does mean that when the listenerClass is `external-stable`, the operator will need to be
/// able to access the external address (eg: Load Balancer).
///
/// [Listener]: ::stackable_operator::crd::listener::v1alpha1::Listener
// NOTE (@NickLarsenNZ): If we want to keep this traffic internal, we would need to choose one of
// the RoleGroups headless services - or make a dedicated ClusterIP service for the operator to use.
fn zk_mgmt_addr(
    zk_name: &ClusterName,
    zk_namespace: &NamespaceName,
    zookeeper_security: &ZookeeperSecurity,
    cluster_info: &KubernetesClusterInfo,
) -> String {
    // Rust ZooKeeper client does not support client-side load-balancing, so use
    // (load-balanced) global service instead.
    format!(
        "{hostname}:{port}",
        hostname = role_listener_fqdn(zk_name, zk_namespace, &ZookeeperRole::Server, cluster_info),
        port = zookeeper_security.client_port(),
    )
}

/// How long to wait before retrying a reconcile that left a ZooKeeper session behind.
///
/// A request that times out does not close its connection, because closing it cleanly would need
/// an answer from the ensemble that just stopped answering. The connection therefore lingers,
/// until either the ensemble gets round to the close or the operating system gives up on a dead
/// one. Retrying every 5 seconds would keep stacking these up on an ensemble that is already
/// struggling, so these retries wait a minute instead.
const ABANDONED_SESSION_REQUEUE: Duration = Duration::from_secs(60);

/// How long to wait before retrying a reconcile that failed for any other reason.
const DEFAULT_REQUEUE: Duration = Duration::from_secs(5);

pub fn error_policy(
    _obj: Arc<DeserializeGuard<v1alpha1::ZookeeperZnode>>,
    error: &Error,
    _ctx: Arc<Ctx>,
) -> controller::Action {
    let requeue_after = if error.abandoned_zookeeper_session() {
        ABANDONED_SESSION_REQUEUE
    } else {
        DEFAULT_REQUEUE
    };
    controller::Action::requeue(*requeue_after)
}

/// Shared helpers for building validated test znodes from minimal YAML fixtures.
#[cfg(test)]
pub(crate) mod test_support {
    use stackable_operator::{
        crd::listener,
        v2::controller_utils::{get_cluster_name, get_namespace},
    };

    use crate::{
        crd::{authentication::DereferencedAuthenticationClasses, v1alpha1},
        zk_controller::test_support::{minimal_zk, operator_environment},
        znode_controller::{
            dereference::DereferencedObjects,
            validate::{ValidatedZnode, validate},
        },
    };

    /// Parses a minimal `ZookeeperZnode` test fixture, defaulting `namespace`/`uid` so the validate
    /// step can build a [`ValidatedZnode`].
    pub fn minimal_znode(yaml: &str) -> v1alpha1::ZookeeperZnode {
        let mut znode: v1alpha1::ZookeeperZnode =
            yaml_serde::from_str(yaml).expect("invalid test ZookeeperZnode YAML");
        znode
            .metadata
            .namespace
            .get_or_insert_with(|| "default".to_owned());
        znode
            .metadata
            .uid
            .get_or_insert_with(|| "e5dbf9c2-d8b0-4c1e-9f4a-1d2e3f4a5b6c".to_owned());
        znode
    }

    /// The `ZookeeperCluster` that the znode fixtures reference. The znode validate step reads the
    /// image, security settings and cluster operation from it.
    pub fn referenced_zk() -> v1alpha1::ZookeeperCluster {
        minimal_zk(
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
                    replicas: 3
            "#,
        )
    }

    /// Runs the real validate step against a minimal (auth-free) fixture and the referenced
    /// cluster's role Listener, returning the result so tests can assert on validation errors.
    pub fn try_validate(
        znode: &v1alpha1::ZookeeperZnode,
        maybe_role_listener: Option<listener::v1alpha1::Listener>,
    ) -> Result<ValidatedZnode, super::validate::Error> {
        let zk = referenced_zk();
        validate(
            znode,
            &DereferencedObjects {
                zk_name: get_cluster_name(&zk).expect("the fixture has a valid cluster name"),
                zk_namespace: get_namespace(&zk).expect("the fixture has a namespace"),
                zk,
                authentication_classes: DereferencedAuthenticationClasses::new_for_tests(),
                maybe_role_listener,
            },
            &operator_environment(),
        )
    }

    /// Runs the real validate step against a minimal (auth-free) fixture whose role Listener
    /// publishes `node-0:2282`, the secure client port that the referenced cluster serves because
    /// its fixture keeps TLS enabled.
    pub fn validated_znode(znode: &v1alpha1::ZookeeperZnode) -> ValidatedZnode {
        use crate::{
            crd::ZOOKEEPER_SERVER_PORT_NAME,
            listener_addresses::test_support::{ingress_address, role_listener},
        };

        try_validate(
            znode,
            Some(role_listener(Some(vec![ingress_address(
                "node-0",
                ZOOKEEPER_SERVER_PORT_NAME,
                2282,
            )]))),
        )
        .expect("validate should succeed for the test fixture")
    }
}

#[cfg(test)]
mod tests {
    use super::{CONTROLLER_NAME, CleanupPlan, DerivedZnodePath};

    const UID: &str = "e5dbf9c2-d8b0-4c1e-9f4a-1d2e3f4a5b6c";

    #[test]
    fn test_constants() {
        // Test that dereferencing the constants does not panic.
        let _ = *CONTROLLER_NAME;
    }

    #[test]
    fn cleanup_deletes_the_derived_znode_path() {
        assert_eq!(
            CleanupPlan::new(UID, &format!("/znode-{UID}")),
            CleanupPlan {
                delete: DerivedZnodePath::from_uid(UID),
                keep: None,
            }
        );
    }

    #[test]
    fn cleanup_keeps_an_overridden_znode_path() {
        // `status.znodePath` names someone else's znode, e.g. another ZookeeperZnode's path or
        // a well-known one. Only the path derived from this object's uid may be deleted.
        for overridden_path in ["/znode-0b5b8f8e-3d4c-4b59-8f10-6f1c2a3b4c5d", "/hbase", "/"] {
            assert_eq!(
                CleanupPlan::new(UID, overridden_path),
                CleanupPlan {
                    delete: DerivedZnodePath::from_uid(UID),
                    keep: Some(overridden_path),
                }
            );
        }
    }
}

mod znode_mgmt {
    use std::{collections::VecDeque, future::Future, net::SocketAddr, time::Duration};

    use snafu::{OptionExt, ResultExt, Snafu};
    use tokio::{net::lookup_host, time::timeout};
    use tokio_zookeeper::{Acl, Permission, ZooKeeper};

    #[derive(Snafu, Debug)]
    pub enum Error {
        #[snafu(display("invalid address {}", addr))]
        InvalidAddr {
            source: std::io::Error,
            addr: String,
        },
        #[snafu(display("address {addr:?} did not resolve to any socket addresses"))]
        AddrResolution { addr: String },
        #[snafu(display("failed to resolve {addr:?} within {timeout:?}"))]
        ResolveTimeout {
            source: tokio::time::error::Elapsed,
            addr: String,
            timeout: Duration,
        },
        #[snafu(display("failed to connect to {addr:?}"))]
        Connect {
            source: tokio_zookeeper::error::Error,
            addr: SocketAddr,
        },
        #[snafu(display("failed to connect to {addr:?} within {timeout:?}"))]
        ConnectTimeout {
            source: tokio::time::error::Elapsed,
            addr: SocketAddr,
            timeout: Duration,
        },
        #[snafu(display(
            "{request} request for znode {path:?} was not answered within {timeout:?}"
        ))]
        RequestTimeout {
            source: tokio::time::error::Elapsed,
            request: &'static str,
            path: String,
            timeout: Duration,
        },
        #[snafu(display("{request} request for znode {path:?} failed"))]
        RequestProtocol {
            source: tokio_zookeeper::error::Error,
            request: &'static str,
            path: String,
        },
        #[snafu(display("failed to create znode {path:?}"))]
        CreateZnode {
            source: tokio_zookeeper::error::Create,
            path: String,
        },
        #[snafu(display("failed to delete znode {path:?}"))]
        DeleteZnode {
            source: tokio_zookeeper::error::Delete,
            path: String,
        },
    }

    impl Error {
        /// Whether giving up left a live ZooKeeper session behind.
        ///
        /// Only a timed-out request can leave a session behind, because a session exists only
        /// once the connection is established (see [`REQUEST_TIMEOUT`]). A connect that times out
        /// usually has not opened a session yet, and a failed address lookup never reached the
        /// ensemble at all.
        pub fn abandoned_session(&self) -> bool {
            matches!(self, Error::RequestTimeout { .. })
        }
    }

    /// How long to wait for the ensemble's address to resolve before giving up.
    ///
    /// DNS lookups have no deadline of their own and can hang for a long time when CoreDNS is
    /// unreachable. The lookup itself keeps running in the background; the timeout only frees up
    /// the reconcile.
    const RESOLVE_TIMEOUT: Duration = Duration::from_secs(10);

    /// How long to wait for a connection to the ZooKeeper ensemble before giving up.
    ///
    /// Connecting has no deadline of its own, and when the ensemble's Service is already gone the
    /// attempt is silently dropped rather than refused, so the kernel keeps retrying for over two
    /// minutes. That is long enough to hold up the deletion of an entire Namespace.
    const CONNECT_TIMEOUT: Duration = Duration::from_secs(10);

    /// How long to wait for one request on an established ZooKeeper connection before giving up.
    ///
    /// Requests have no deadline of their own either, so if the ensemble's Pods vanish while a
    /// znode is being deleted, the request simply never comes back and the kernel only gives up on
    /// the dead connection after about 15 minutes.
    const REQUEST_TIMEOUT: Duration = Duration::from_secs(10);

    /// Sends a single ZooKeeper request, bounded by [`REQUEST_TIMEOUT`].
    ///
    /// Both ways the connection itself can fail the request - the timeout and a protocol error -
    /// are turned into an [`Error`] here, so callers are left with only ZooKeeper's own answer to
    /// match on.
    async fn request<T>(
        request: &'static str,
        path: &str,
        zk_request: impl Future<Output = Result<T, tokio_zookeeper::error::Error>>,
    ) -> Result<T, Error> {
        timeout(REQUEST_TIMEOUT, zk_request)
            .await
            .context(RequestTimeoutSnafu {
                request,
                path,
                timeout: REQUEST_TIMEOUT,
            })?
            .context(RequestProtocolSnafu { request, path })
    }

    async fn connect(addr: &str) -> Result<ZooKeeper, Error> {
        tracing::debug!(addr, "Connecting to ZooKeeper");
        // TODO: Happy eyeballs?
        let addr = timeout(RESOLVE_TIMEOUT, lookup_host(addr))
            .await
            .context(ResolveTimeoutSnafu {
                addr,
                timeout: RESOLVE_TIMEOUT,
            })?
            .context(InvalidAddrSnafu { addr })?
            .next()
            .context(AddrResolutionSnafu { addr })?;
        let (zk, _) = timeout(CONNECT_TIMEOUT, ZooKeeper::connect(&addr))
            .await
            .context(ConnectTimeoutSnafu {
                addr,
                timeout: CONNECT_TIMEOUT,
            })?
            .context(ConnectSnafu { addr })?;
        tracing::debug!("Connected to ZooKeeper");
        Ok(zk)
    }

    #[tracing::instrument]
    /// Creates a znode, and ensure that any metadata (such as ACLs) match the desired state
    pub async fn ensure_znode_exists(addr: &str, path: &str) -> Result<(), Error> {
        tracing::info!(znode = path, "Creating ZNode");
        let zk = connect(addr).await?;
        let create_request = zk.create(
            path,
            vec![],
            vec![Acl {
                perms: Permission::ALL,
                scheme: "world".to_string(),
                id: "anyone".to_string(),
            }],
            tokio_zookeeper::CreateMode::Persistent,
        );
        let create_res = request("create", path, create_request).await?;
        match create_res {
            Ok(_) => {
                tracing::info!(znode = "Created ZNode");
                Ok(())
            }
            Err(tokio_zookeeper::error::Create::NodeExists) => {
                tracing::info!(znode = "ZNode already exists, ignoring...");
                Ok(())
            }
            Err(err) => Err(err).context(CreateZnodeSnafu { path }),
        }
    }

    #[tracing::instrument]
    /// Deletes a znode recursively
    ///
    /// Returns `Ok` if the znode could not be found (for idempotence).
    pub async fn ensure_znode_missing(addr: &str, path: &str) -> Result<(), Error> {
        tracing::info!(znode = path, "Deleting ZNode");
        let zk = connect(addr).await?;
        let mut queue = VecDeque::new();
        queue.push_front(path.to_string());
        while let Some(curr_path) = queue.pop_front() {
            tracing::info!(
                znode = curr_path.as_str(),
                ?queue,
                "Deleting ZNode from queue"
            );
            let children = request("get_children", &curr_path, zk.get_children(&curr_path)).await?;
            match children {
                None => {
                    tracing::warn!(
                        znode = curr_path.as_str(),
                        "ZNode could not be found, assuming it has already been deleted..."
                    );
                }
                Some(children) if children.is_empty() => {
                    tracing::info!(
                        znode = curr_path.as_str(),
                        "ZNode has no children, deleting..."
                    );
                    let delete_res =
                        request("delete", &curr_path, zk.delete(&curr_path, None)).await?;
                    match delete_res {
                        Ok(_) => tracing::info!(znode = curr_path.as_str(), "Deleted ZNode"),
                        Err(tokio_zookeeper::error::Delete::NoNode) => tracing::info!(
                            znode = curr_path.as_str(),
                            "ZNode couldn't be found, assuming it has already been deleted..."
                        ),
                        Err(err) => return Err(err).context(DeleteZnodeSnafu { path }),
                    }
                }
                Some(children) => {
                    tracing::info!(
                        znode = curr_path.as_str(),
                        ?children,
                        "ZNode has children, scheduling them for deletion..."
                    );
                    queue.push_front(curr_path.clone());
                    for child in children {
                        queue.push_front(format!("{}/{}", curr_path, child));
                    }
                }
            }
        }
        Ok(())
    }
}
