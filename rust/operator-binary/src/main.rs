// TODO: Look into how to properly resolve `clippy::result_large_err`.
// This will need changes in our and upstream error types.
#![allow(clippy::result_large_err)]
use std::sync::Arc;

use anyhow::anyhow;
use clap::Parser;
use crd::{
    APP_NAME, ZOOKEEPER_OPERATOR_NAME, ZookeeperCluster, ZookeeperClusterVersion, ZookeeperZnode,
    ZookeeperZnodeVersion, v1alpha1,
};
use futures::{FutureExt, StreamExt, TryFutureExt};
use stackable_operator::{
    YamlSchema,
    cli::{Command, RunArguments},
    crd::listener::v1alpha1::Listener,
    eos::EndOfSupportChecker,
    k8s_openapi::api::{
        apps::v1::StatefulSet,
        core::v1::{ConfigMap, Service, ServiceAccount},
        policy::v1::PodDisruptionBudget,
        rbac::v1::RoleBinding,
    },
    kube::{
        CustomResourceExt as _, Resource,
        core::DeserializeGuard,
        runtime::{
            Controller,
            events::{Recorder, Reporter},
            reflector::ObjectRef,
            watcher,
        },
    },
    logging::controller::report_controller_reconciled,
    shared::yaml::SerializeOptions,
    telemetry::Tracing,
    utils::signal::{self, SignalWatcher},
    webhook::health::HealthCheckRegistry,
};

use crate::{
    webhooks::conversion::create_webhook_server, zk_controller::ZK_FULL_CONTROLLER_NAME,
    znode_controller::ZNODE_FULL_CONTROLLER_NAME,
};

pub mod crd;
mod discovery;
mod listener_addresses;
mod webhooks;
mod zk_controller;
mod znode_controller;

mod built_info {
    use std::{str::FromStr, sync::LazyLock};

    include!(concat!(env!("OUT_DIR"), "/built.rs"));

    pub static PKG_VERSION_SEMVER: LazyLock<semver::Version> = LazyLock::new(|| {
        semver::Version::from_str(PKG_VERSION)
            .expect("PKG_VERSION must be able to be parsed as semver")
    });
}

#[derive(clap::Parser)]
#[clap(about, author)]
struct Opts {
    #[clap(subcommand)]
    cmd: Command,
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let opts = Opts::parse();
    match opts.cmd {
        Command::Crd => {
            ZookeeperCluster::merged_crd(ZookeeperClusterVersion::V1Alpha1)?
                .print_yaml_schema(built_info::PKG_VERSION, &SerializeOptions::default())?;
            ZookeeperZnode::merged_crd(ZookeeperZnodeVersion::V1Alpha1)?
                .print_yaml_schema(built_info::PKG_VERSION, &SerializeOptions::default())?;
        }
        Command::Run(RunArguments {
            operator_environment,
            watch_namespace,
            maintenance,
            common,
        }) => {
            // NOTE (@NickLarsenNZ): Before stackable-telemetry was used:
            // - The console log level was set by `ZOOKEEPER_OPERATOR_LOG`, and is now `CONSOLE_LOG` (when using Tracing::pre_configured).
            // - The file log level was set by `ZOOKEEPER_OPERATOR_LOG`, and is now set via `FILE_LOG` (when using Tracing::pre_configured).
            // - The file log directory was set by `ZOOKEEPER_OPERATOR_LOG_DIRECTORY`, and is now set by `ROLLING_LOGS_DIR` (or via `--rolling-logs <DIRECTORY>`).
            let _tracing_guard =
                Tracing::pre_configured(built_info::PKG_NAME, common.telemetry).init()?;

            tracing::info!(
                built_info.pkg_version = built_info::PKG_VERSION,
                built_info.git_version = built_info::GIT_VERSION,
                built_info.target = built_info::TARGET,
                built_info.built_time_utc = built_info::BUILT_TIME_UTC,
                built_info.rustc_version = built_info::RUSTC_VERSION,
                "Starting {description}",
                description = built_info::PKG_DESCRIPTION
            );

            // Watches for the SIGTERM signal and sends a signal to all receivers, which gracefully
            // shuts down all concurrent tasks below (EoS checker, controller).
            let sigterm_watcher = SignalWatcher::sigterm()?;

            let eos_checker =
                EndOfSupportChecker::new(built_info::BUILT_TIME_UTC, &maintenance.end_of_support)?
                    .run(sigterm_watcher.handle())
                    .map(anyhow::Ok);

            let client = stackable_operator::client::initialize_operator(
                Some(ZOOKEEPER_OPERATOR_NAME.to_string()),
                &common.cluster_info,
            )
            .await?;

            let mut readiness_checks = HealthCheckRegistry::new();
            let zookeeper_cluster_crd_check = readiness_checks.register(format!(
                "CRD {crd} established",
                crd = v1alpha1::ZookeeperCluster::crd_name()
            ));
            let zookeeper_znode_crd_check = readiness_checks.register(format!(
                "CRD {crd} established",
                crd = v1alpha1::ZookeeperZnode::crd_name()
            ));

            let webhook_server = create_webhook_server(
                &operator_environment,
                maintenance.disable_crd_maintenance,
                readiness_checks,
                client.as_kube_client(),
            )
            .await?;

            let webhook_server = webhook_server
                .run(sigterm_watcher.handle())
                .map_err(|err| anyhow!(err).context("failed to run webhook server"));

            let zk_controller = Controller::new(
                watch_namespace.get_api::<DeserializeGuard<v1alpha1::ZookeeperCluster>>(&client),
                watcher::Config::default(),
            );

            let zk_event_recorder = Arc::new(Recorder::new(
                client.as_kube_client(),
                Reporter {
                    controller: ZK_FULL_CONTROLLER_NAME.to_string(),
                    instance: None,
                },
            ));
            let zk_controller = zk_controller
                .owns(
                    watch_namespace.get_api::<DeserializeGuard<ConfigMap>>(&client),
                    watcher::Config::default(),
                )
                // The discovery ConfigMap advertises the addresses that the listener operator
                // publishes on the role Listener, so a reconciliation must run once they appear
                // or change.
                .owns(
                    watch_namespace.get_api::<DeserializeGuard<Listener>>(&client),
                    watcher::Config::default(),
                )
                .owns(
                    watch_namespace.get_api::<DeserializeGuard<PodDisruptionBudget>>(&client),
                    watcher::Config::default(),
                )
                .owns(
                    watch_namespace.get_api::<DeserializeGuard<RoleBinding>>(&client),
                    watcher::Config::default(),
                )
                .owns(
                    watch_namespace.get_api::<DeserializeGuard<Service>>(&client),
                    watcher::Config::default(),
                )
                .owns(
                    watch_namespace.get_api::<DeserializeGuard<ServiceAccount>>(&client),
                    watcher::Config::default(),
                )
                .owns(
                    watch_namespace.get_api::<DeserializeGuard<StatefulSet>>(&client),
                    watcher::Config::default(),
                )
                .graceful_shutdown_on(sigterm_watcher.handle())
                .run(
                    zk_controller::reconcile_zk,
                    zk_controller::error_policy,
                    Arc::new(zk_controller::Ctx {
                        operator_environment: operator_environment.clone(),
                        client: client.clone(),
                    }),
                )
                // We can let the reporting happen in the background
                .for_each_concurrent(
                    16, // concurrency limit
                    |result| {
                        // The event_recorder needs to be shared across all invocations, so that
                        // events are correctly aggregated
                        let event_recorder = zk_event_recorder.clone();
                        async move {
                            report_controller_reconciled(
                                &event_recorder,
                                ZK_FULL_CONTROLLER_NAME,
                                &result,
                            )
                            .await;
                        }
                    },
                )
                .map(anyhow::Ok);

            let znode_controller = Controller::new(
                watch_namespace.get_api::<DeserializeGuard<v1alpha1::ZookeeperZnode>>(&client),
                watcher::Config::default(),
            );
            let znode_event_recorder = Arc::new(Recorder::new(
                client.as_kube_client(),
                Reporter {
                    controller: ZNODE_FULL_CONTROLLER_NAME.to_string(),
                    instance: None,
                },
            ));

            let znode_store = znode_controller.store();
            let znode_controller = znode_controller
                .owns(
                    watch_namespace.get_api::<DeserializeGuard<ConfigMap>>(&client),
                    watcher::Config::default(),
                )
                .watches(
                    watch_namespace
                        .get_api::<DeserializeGuard<v1alpha1::ZookeeperCluster>>(&client),
                    watcher::Config::default(),
                    move |zk| {
                        znode_store
                            .state()
                            .into_iter()
                            .filter(move |znode| {
                                let Ok(znode) = &znode.0 else {
                                    return false;
                                };
                                let zk_meta = zk.meta();
                                zk_meta.namespace == znode.spec.cluster_ref.namespace
                                    && zk_meta.name == znode.spec.cluster_ref.name
                            })
                            .map(|znode| ObjectRef::from_obj(&*znode))
                    },
                )
                .graceful_shutdown_on(sigterm_watcher.handle())
                .run(
                    znode_controller::reconcile_znode,
                    znode_controller::error_policy,
                    Arc::new(znode_controller::Ctx {
                        client: client.clone(),
                        operator_environment,
                        event_recorder: znode_event_recorder.clone(),
                    }),
                )
                // We can let the reporting happen in the background
                .for_each_concurrent(
                    16, // concurrency limit
                    move |result| {
                        // The event_recorder needs to be shared across all invocations, so that
                        // events are correctly aggregated
                        let event_recorder = znode_event_recorder.clone();
                        async move {
                            report_controller_reconciled(
                                &event_recorder,
                                ZNODE_FULL_CONTROLLER_NAME,
                                &result,
                            )
                            .await;
                        }
                    },
                )
                .map(anyhow::Ok);

            let delayed_zk_controller = async {
                signal::crd_established(&client, v1alpha1::ZookeeperCluster::crd_name()).await?;
                zookeeper_cluster_crd_check.mark_passed();
                zk_controller.await
            };

            let delayed_znode_controller = async {
                signal::crd_established(&client, v1alpha1::ZookeeperZnode::crd_name()).await?;
                zookeeper_znode_crd_check.mark_passed();
                znode_controller.await
            };

            // kube-runtime's Controller will tokio::spawn each reconciliation, so this only concerns the internal watch machinery
            futures::try_join!(
                delayed_zk_controller,
                delayed_znode_controller,
                eos_checker,
                webhook_server
            )?;
        }
    }

    Ok(())
}
