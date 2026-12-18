# Changelog

All notable changes to this project will be documented in this file.

## [Unreleased]

### Added

- Add the `config.containerdebug` field to roles and role groups ([#1108]).
- Add `status.observedGeneration` to the status of the ZookeeperCluster. It is the
  `metadata.generation` which was last reconciled successfully. If it is lower than the current
  one, then the current spec is not applied ([#1124]).
- Add `status.reconciledByOperatorVersion` to the status of the ZookeeperCluster. It is the version of
  the operator which last reconciled the cluster successfully, so it shows whether the cluster
  was reconciled after an operator upgrade ([#1124]).

### Changed

- Bump `stackable-operator` to 0.123.0 ([#1116]).
- Bump `stackable-operator` to 0.124.0 ([#1121]).
- All containers the operator creates now set `allowPrivilegeEscalation: false` and drop all
  capabilities, so product Pods meet the `restricted` Pod Security Standard ([#1121]).

### Fixed

- Fresh clusters created with `clusterOperation.reconciliationPaused` set to `true` no longer put
  the operator into an endless reconciliation loop ([#1116]).
- The Zookeeper container now reports the exit status of the running process.
  Previously, the status was discarded and the container always exited `0`,
  so a crashed Zookeeper was reported to Kubernetes as a clean exit ([#1116]).
- An `ZookeeperCluster` with a non-ASCII `spec.image.productVersion` or custom image tag no longer
  crashes the operator. Resolving the product image panicked when it truncated the version label
  at a byte inside a multi-byte character, which put the operator into `CrashLoopBackOff` and
  stopped the reconciliation of every ZooKeeper cluster until the object was deleted. The object
  is now rejected with a reconciliation error ([#1116]).
- Deleting a `ZookeeperZnode` now deletes only the ZNode derived from its metadata.uid. A ZNode set
  through `status.znodePath` is kept and must be deleted manually.
  Previously the `status.znodePath` ZNode was deleted, so anyone allowed to write the status subresource
  could make the operator delete any ZNode in the ensemble ([#1118]).
- Update the conditions of the ZookeeperCluster if the reconciliation failed. Before, they kept
  showing the state of the last successful reconciliation, e.g. `Available=True` or
  `ReconciliationPaused=True`. The error itself is not part of the status, it is only published
  as an Event ([#1124]).

[#1108]: https://github.com/stackabletech/zookeeper-operator/pull/1108
[#1116]: https://github.com/stackabletech/zookeeper-operator/pull/1116
[#1118]: https://github.com/stackabletech/zookeeper-operator/pull/1118
[#1121]: https://github.com/stackabletech/zookeeper-operator/pull/1121
[#1124]: https://github.com/stackabletech/zookeeper-operator/pull/1124

## [26.7.1] - 2026-12-16

This release only contains dependency updates.

## [26.11.0] - 2026-11-20

## [26.11.0-rc1] - 2026-11-19

### Added

- Support floating tags for product images via the new `spec.image.stackableVersionPolicy` field
  ([#1086]).
- BREAKING: Enable auto-purge feature for data directory cleanup ([#1068]).
- Add `/ready` endpoint to the operator Deployment, which reports the CRD installation status ([#1090]).
- The logs of the `containerdebug` process are now collected by the Vector agent and forwarded to
  the Vector aggregator ([#1106]).

### Changed

- BREAKING: `spec.image.stackableVersion` must now be a full, valid semver version, e.g. `26.7.1`.
  Abbreviated values such as `26.7` are no longer accepted ([#1086]).
- BREAKING: `spec.image.pullPolicy` now defaults to `IfNotPresent` for non-floating tags instead of
  always defaulting to `Always` ([#1086]).
- Internal operator refactoring: introduce a build() step in the reconciler that
  assembles all relevant Kubernetes resources before anything is applied ([#1053]).
- Bump `stackable-operator` to 0.121.0 ([#1063], [#1077], [#1086], [#1090], [#1097]).
- The RBAC ServiceAccount and RoleBinding are now built with the operator-rs `v2::rbac`
  functions and carry the full set of recommended labels ([#1060]).
- BREAKING: The `servers` role is now required by the CRD.
  Previously a ZookeeperCluster without it was accepted by the API server but failed reconciliation ([#1060]).
- The reconciler now applies resources and derives the cluster status in discrete
  apply and update_status steps for the `zk_controller` and `znode_controller` ([#1069]).
- All product containers now run with `securityContext.runAsNonRoot` set to `true` to improve security ([#1070]).
- Remove the `app.kubernetes.io/component` and `app.kubernetes.io/role-group` labels from the
  resources they don't apply to (previously set to `none` or the placeholder value `discovery`)
  ([#1077], [#1102]).
- Environment variable overrides (`envOverrides`) are now merged into the operator-set
  environment variables by name, so an override replaces the operator's value instead of
  producing a duplicated entry whose precedence depended on Kubernetes' duplicate-name
  handling ([#1077]).
- Make operations infallible where dependent on static inputs ([#1084]).
- Support Vector 0.58.0 ([#1093], [#1098], [#1099], [#1100]).
- All pods now set `securityContext.seccompProfile.type` to `RuntimeDefault` ([#1097]).
- Replace the unmaintained `serde_yaml` with `yaml_serde` ([#1097]).
- The operator Deployment runs with a restricted security context and a read-only root filesystem, so it can be deployed into namespaces that enforce the `restricted` Pod Security Standard ([#1101]).
- An existing discovery ConfigMap is kept unchanged while the role listener has no address and a new one is only created once the address is available.
  Previously, reconciliation failed while the address was missing ([#1069], [#1105]).

### Fixed

- Fix a longstanding problem of including empty `categories`, `shortNames` and `additionalPrinterColumns` in the CRDs,
  which could cause problems with GitOps tools (e.g. ArgoCD) reporting a diff in the custom resources.
  See [our internal issue](https://github.com/stackabletech/hdfs-operator/issues/626) and [the fix](https://github.com/kube-rs/kube/pull/2042) for details ([#1070]).
- The operator now watches all resources that it creates and early-exits the reconcile action when the
  cluster is marked for deletion ([#1079]).
- The `containerdebug` process writes its log file again. The operator set
  `CONTAINERDEBUG_LOG_DIRECTORY`, which containerdebug stopped reading in its version 0.2.0 when it
  moved to `stackable-telemetry`; the directory is now set via `FILE_LOG_DIRECTORY`. The file is
  rotated hourly and at most two files are kept, because rotation is opt-in ([#1106]).
- Deleting a Namespace is no longer held up by the znode finalizer, which could block it for up to
  15 minutes when the ZooKeeper ensemble was already gone. Resolving the ensemble's address,
  connecting to it and each request now give up after 10 seconds and are retried, instead of
  waiting for the operating system to notice that the connection is dead. Creating a znode is
  bounded the same way and can now fail with a timeout error ([#1109]).

[#1053]: https://github.com/stackabletech/zookeeper-operator/pull/1053
[#1060]: https://github.com/stackabletech/zookeeper-operator/pull/1060
[#1063]: https://github.com/stackabletech/zookeeper-operator/pull/1063
[#1068]: https://github.com/stackabletech/zookeeper-operator/pull/1068
[#1069]: https://github.com/stackabletech/zookeeper-operator/pull/1069
[#1070]: https://github.com/stackabletech/zookeeper-operator/pull/1070
[#1077]: https://github.com/stackabletech/zookeeper-operator/pull/1077
[#1079]: https://github.com/stackabletech/zookeeper-operator/pull/1079
[#1084]: https://github.com/stackabletech/zookeeper-operator/pull/1084
[#1086]: https://github.com/stackabletech/zookeeper-operator/pull/1086
[#1090]: https://github.com/stackabletech/zookeeper-operator/pull/1090
[#1093]: https://github.com/stackabletech/zookeeper-operator/pull/1093
[#1097]: https://github.com/stackabletech/zookeeper-operator/pull/1097
[#1098]: https://github.com/stackabletech/zookeeper-operator/pull/1098
[#1099]: https://github.com/stackabletech/zookeeper-operator/pull/1099
[#1100]: https://github.com/stackabletech/zookeeper-operator/pull/1100
[#1101]: https://github.com/stackabletech/zookeeper-operator/pull/1101
[#1102]: https://github.com/stackabletech/zookeeper-operator/pull/1102
[#1105]: https://github.com/stackabletech/zookeeper-operator/pull/1105
[#1106]: https://github.com/stackabletech/zookeeper-operator/pull/1106
[#1109]: https://github.com/stackabletech/zookeeper-operator/pull/1109

## [26.7.0] - 2026-07-21

## [26.7.0-rc1] - 2026-07-16

### Added

- BREAKING: Add required CLI argument and env var to set the image repository used to construct final product image names: `IMAGE_REPOSITORY` (`--image-repository`), eg. `oci.example.org/my/namespace` ([#1028]).

### Changed

- Document Helm deployed RBAC permissions and remove unnecessary permissions ([#1020]).
- BREAKING: `configOverrides` now only accepts the known config files (`zoo.cfg` and
  `security.properties`).
  Previously, arbitrary file names were silently accepted and ignored ([#1027]).
- Bump `stackable-operator` to 0.113.3 ([#1027], [#1028], [#1048]).
- Internal operator refactoring: introduce dereference() and validate() steps in the reconciler ([#1034]).
- test: Bump vector-aggregator to 0.55.0, replace /graphql call with gRPC call ([#1038]).
- BREAKING: Removed product-config machinery. This is a breaking change in terms of configuration.
  Users relying on the product-config `properties.yaml` file have to set these properties via the CRD ([#1041]).

[#1020]: https://github.com/stackabletech/zookeeper-operator/pull/1020
[#1027]: https://github.com/stackabletech/zookeeper-operator/pull/1027
[#1028]: https://github.com/stackabletech/zookeeper-operator/pull/1028
[#1034]: https://github.com/stackabletech/zookeeper-operator/pull/1034
[#1038]: https://github.com/stackabletech/zookeeper-operator/pull/1038
[#1041]: https://github.com/stackabletech/zookeeper-operator/pull/1041
[#1048]: https://github.com/stackabletech/zookeeper-operator/pull/1048

## [26.3.0] - 2026-03-16

## [26.3.0-rc1] - 2026-03-16

### Added

- Add conversion webhook ([#1007]).
- Add `ZOOCFGDIR` env var to `/stackable/rwconfig` to improve shell script usage like `zkCleanup.sh` ([#988]).
- Support objectOverrides using `.spec.objectOverrides`.
  See [objectOverrides concepts page](https://docs.stackable.tech/home/nightly/concepts/overrides/#object-overrides) for details ([#987]).
- Enable the [restart-controller](https://docs.stackable.tech/home/nightly/commons-operator/restarter/), so that the Pods are automatically restarted on config changes ([#999]).

### Changed

- Bump stackable-operator to 0.108.0, snafu to 0.9, strum to 0.28 ([#1011], [#1013]).
- Gracefully shutdown all concurrent tasks by forwarding the SIGTERM signal ([#1004]).

### Fixed

- Fix "404 page not found" error for the initial object list ([#1013]).

### Removed

- Remove support for ZooKeeper 3.9.3 ([#1001]).

[#987]: https://github.com/stackabletech/zookeeper-operator/pull/987
[#988]: https://github.com/stackabletech/zookeeper-operator/pull/988
[#999]: https://github.com/stackabletech/zookeeper-operator/pull/999
[#1001]: https://github.com/stackabletech/zookeeper-operator/pull/1001
[#1004]: https://github.com/stackabletech/zookeeper-operator/pull/1004
[#1007]: https://github.com/stackabletech/zookeeper-operator/pull/1007
[#1011]: https://github.com/stackabletech/zookeeper-operator/pull/1011
[#1013]: https://github.com/stackabletech/zookeeper-operator/pull/1013

## [25.11.0] - 2025-11-07

## [25.11.0-rc1] - 2025-11-06

### Added

- Add end-of-support checker which can be controlled with environment variables and CLI arguments ([#976]).
  - `EOS_CHECK_MODE` (`--eos-check-mode`) to set the EoS check mode. Currently, only "offline" is supported.
  - `EOS_INTERVAL` (`--eos-interval`) to set the interval in which the operator checks if it is EoS.
  - `EOS_DISABLED` (`--eos-disabled`) to disable the EoS checker completely.
- Helm: Allow Pod `priorityClassName` to be configured ([#974]).
- Add support for `3.9.4` ([#977]).
- Add `prometheus.io/path|port|scheme` annotations to metrics service (for native metrics) ([#978]).

### Changed

- Bump stackable-operator to `0.100.1` ([#982]).
- Deprecate support for `3.9.3` ([#977]).

[#974]: https://github.com/stackabletech/zookeeper-operator/pull/974
[#976]: https://github.com/stackabletech/zookeeper-operator/pull/976
[#977]: https://github.com/stackabletech/zookeeper-operator/pull/977
[#978]: https://github.com/stackabletech/zookeeper-operator/pull/978
[#982]: https://github.com/stackabletech/zookeeper-operator/pull/982

## [25.7.0] - 2025-07-23

## [25.7.0-rc1] - 2025-07-18

### Added

- Adds new telemetry CLI arguments and environment variables ([#938]).
  - Use `--file-log-max-files` (or `FILE_LOG_MAX_FILES`) to limit the number of log files kept.
  - Use `--file-log-rotation-period` (or `FILE_LOG_ROTATION_PERIOD`) to configure the frequency of rotation.
  - Use `--console-log-format` (or `CONSOLE_LOG_FORMAT`) to set the format to `plain` (default) or `json`.
- Add built-in Prometheus support and expose metrics on `/metrics` path of `native-metrics` port ([#955]).
- BREAKING: Add listener support ([#957]).
- Add RBAC rule to helm template for automatic cluster domain detection ([#961]).

### Changed

- BREAKING: Replace stackable-operator `initialize_logging` with stackable-telemetry `Tracing` ([#927], [#934], [#938]).
  - The console log level was set by `ZOOKEEPER_OPERATOR_LOG`, and is now set by `CONSOLE_LOG_LEVEL`.
  - The file log level was set by `ZOOKEEPER_OPERATOR_LOG`, and is now set by `FILE_LOG_LEVEL`.
  - The file log directory was set by `ZOOKEEPER_OPERATOR_LOG_DIRECTORY`, and is now set
    by `FILE_LOG_DIRECTORY` (or via `--file-log-directory <DIRECTORY>`).
  - Replace stackable-operator `print_startup_string` with `tracing::info!` with fields.
- BREAKING: Inject the vector aggregator address into the vector config using the env var `VECTOR_AGGREGATOR_ADDRESS` instead
    of having the operator write it to the vector config ([#933]).
- test: Bump to Vector 0.46.1 ([#942]).
- Use versioned common structs ([#946]).
- BREAKING: Previously this operator would hardcode the UID and GID of the Pods being created to 1000/0, this has changed now ([#950])
  - The `runAsUser` and `runAsGroup` fields will not be set anymore by the operator
  - The defaults from the docker images itself will now apply, which will be different from 1000/0 going forward
  - This is marked as breaking because tools and policies might exist, which require these fields to be set
- BREAKING: Bump stackable-operator to 0.94.0 and update other dependencies ([#961]).
  - The default Kubernetes cluster domain name is now fetched from the kubelet API unless explicitly configured.
  - This requires operators to have the RBAC permission to get nodes/proxy in the apiGroup "". The helm-chart takes care of this.
  - The CLI argument `--kubernetes-node-name` or env variable `KUBERNETES_NODE_NAME` needs to be set. The helm-chart takes care of this.
- The operator helm-chart now grants RBAC `patch` permissions on `events.k8s.io/events`,
  so events can be aggregated (e.g. "error happened 10 times over the last 5 minutes") ([#963]).

### Fixed

- Use `json` file extension for log files ([#932]).
- Allow uppercase characters in domain names ([#961]).

### Removed

- Remove support for ZooKeeper 3.9.2 ([#940]).
- Remove the `lastUpdateTime` field from the stacklet status ([#961]).
- Remove role binding to legacy service accounts ([#961]).

[#927]: https://github.com/stackabletech/zookeeper-operator/pull/927
[#933]: https://github.com/stackabletech/zookeeper-operator/pull/934
[#932]: https://github.com/stackabletech/zookeeper-operator/pull/932
[#934]: https://github.com/stackabletech/zookeeper-operator/pull/934
[#938]: https://github.com/stackabletech/zookeeper-operator/pull/938
[#940]: https://github.com/stackabletech/zookeeper-operator/pull/940
[#942]: https://github.com/stackabletech/zookeeper-operator/pull/942
[#946]: https://github.com/stackabletech/zookeeper-operator/pull/946
[#950]: https://github.com/stackabletech/zookeeper-operator/pull/950
[#955]: https://github.com/stackabletech/zookeeper-operator/pull/955
[#957]: https://github.com/stackabletech/zookeeper-operator/pull/957
[#961]: https://github.com/stackabletech/zookeeper-operator/pull/961
[#963]: https://github.com/stackabletech/zookeeper-operator/pull/963

## [25.3.0] - 2025-03-21

### Added

- The lifetime of auto generated TLS certificates is now configurable with the role and roleGroup
  config property `requestedSecretLifetime`. This helps reduce frequent Pod restarts ([#892]).
- Run a `containerdebug` process in the background of each Zookeeper container to collect debugging information ([#881]).
- Aggregate emitted Kubernetes events on the CustomResources ([#904]).
- Support configuring JVM arguments ([#919]).

### Changed

- Bump stackable-operator to 0.87.2 and stackable-versioned to 0.6.0 ([#921]).
- Default to OCI for image metadata and product image selection ([#905]).

[#881]: https://github.com/stackabletech/zookeeper-operator/pull/881
[#892]: https://github.com/stackabletech/zookeeper-operator/pull/892
[#904]: https://github.com/stackabletech/zookeeper-operator/pull/904
[#905]: https://github.com/stackabletech/zookeeper-operator/pull/905
[#919]: https://github.com/stackabletech/zookeeper-operator/pull/919
[#921]: https://github.com/stackabletech/zookeeper-operator/pull/921

## [24.11.1] - 2025-01-10

### Fixed

- BREAKING: Use distinct ServiceAccounts for the Stacklets, so that multiple Stacklets can be
  deployed in one namespace. Existing Stacklets will use the newly created ServiceAccounts after
  restart ([#889]).

[#889]: https://github.com/stackabletech/zookeeper-operator/pull/889

## [24.11.0] - 2024-11-18

### Added

- The operator can now run on Kubernetes clusters using a non-default cluster domain.
  Use the env var `KUBERNETES_CLUSTER_DOMAIN` or the operator Helm chart property `kubernetesClusterDomain` to set a non-default cluster domain ([#870]).

### Changed

- Reduce CRD size from `483KB` to `57KB` by accepting arbitrary YAML input instead of the underlying schema for the following fields ([#853]):
  - `podOverrides`
  - `affinity`

### Removed

- Remove ZooKeeper 3.8.4 from tests and docs ([#857]).

### Fixed

- Failing to parse one `ZookeeperCluster`/`ZookeeperZnode` should no longer cause the whole operator to stop functioning ([#872]).

[#853]: https://github.com/stackabletech/zookeeper-operator/pull/853
[#857]: https://github.com/stackabletech/zookeeper-operator/pull/857
[#870]: https://github.com/stackabletech/zookeeper-operator/pull/870
[#872]: https://github.com/stackabletech/zookeeper-operator/pull/872

## [24.7.0] - 2024-07-24

### Added

- Allow overriding ZNode path by setting `status.znodePath` ([#799]).

### Changed

- Bump `stackable-operator` to 0.70.0, `product-config` to 0.7.0, and other dependencies ([#812],
  [#833]).

### Fixed

- Processing of corrupted log events fixed; If errors occur, the error
  messages are added to the log event ([#821]).

### Removed

- Support for `3.8.3`, which was deprecated in SDP `24.3` ([#832]).

[#799]: https://github.com/stackabletech/zookeeper-operator/pull/799
[#812]: https://github.com/stackabletech/zookeeper-operator/pull/812
[#821]: https://github.com/stackabletech/zookeeper-operator/pull/821
[#832]: https://github.com/stackabletech/zookeeper-operator/pull/832
[#833]: https://github.com/stackabletech/zookeeper-operator/pull/833

## [24.3.0] - 2024-03-20

### Added

- More CRD documentation ([#749]).
- Helm: support labels in values.yaml ([#763]).
- Support for `3.8.4` ([#783])
- Support for `3.9.2` ([#788]).

### Changed

- Use new label builders ([#757]).
- Use explicit match arms for AuthenticationClassProvider ([#757]).

### Fixed

- `configOverrides` are now able to overwrite configs written by the operator ([#762]).

### Removed

- [BREAKING] Removed legacy node selector on roleGroups ([#757]).
- Support for `3.8.1` ([#771]).

[#749]: https://github.com/stackabletech/zookeeper-operator/pull/749
[#757]: https://github.com/stackabletech/zookeeper-operator/pull/757
[#762]: https://github.com/stackabletech/zookeeper-operator/pull/762
[#763]: https://github.com/stackabletech/zookeeper-operator/pull/763
[#771]: https://github.com/stackabletech/zookeeper-operator/pull/771
[#783]: https://github.com/stackabletech/zookeeper-operator/pull/783
[#788]: https://github.com/stackabletech/zookeeper-operator/pull/788

## [23.11.0] - 2023-11-24

### Added

- Default stackableVersion to operator version ([#711]).
- Configuration overrides for the JVM security properties, such as DNS caching ([#715]).
- Support PodDisruptionBudgets ([#730], [#731]).
- Support for ZooKeeper 3.8.3 added ([#732]).
- Support graceful shutdown ([#740]).

### Changed

- `vector` `0.26.0` -> `0.33.0` ([#709], [#732]).
- Let secret-operator handle certificate conversion ([#695]).
- [BREAKING]: removed the `logging` layer in the `clusterConfig` CRD to make logging config consistent with other operators ([#739]).

## Removed

- Support for ZooKeeper 3.5.8, 3.6.3, 3.7.0, 3.8.0 ([#732]).

[#695]: https://github.com/stackabletech/zookeeper-operator/pull/695
[#709]: https://github.com/stackabletech/zookeeper-operator/pull/709
[#711]: https://github.com/stackabletech/zookeeper-operator/pull/711
[#715]: https://github.com/stackabletech/zookeeper-operator/pull/715
[#730]: https://github.com/stackabletech/zookeeper-operator/pull/730
[#731]: https://github.com/stackabletech/zookeeper-operator/pull/731
[#732]: https://github.com/stackabletech/zookeeper-operator/pull/732
[#739]: https://github.com/stackabletech/zookeeper-operator/pull/739
[#740]: https://github.com/stackabletech/zookeeper-operator/pull/740

## [23.7.0] - 2023-07-14

### Added

- Generate OLM bundle for Release 23.4.0 ([#672]).
- Expose `ZOOKEEPER_CLIENT_PORT` in discovery CM ([#675], [#676]).
- Support for ZooKeeper `3.8.1` ([#689]).
- Set explicit resources on all containers ([#693], [#699]).
- Added kuttl test suites ([#696]).
- Support podOverrides ([#698], [#702]).

### Fixed

- Missing CRD defaults for `status.conditions` field ([#682]).
- Increase the size limit of the log volume ([#704]).

### Changed

- Operator-rs: `0.40.2` -> `0.44.0` ([#673], [#693], [#697], [#704]).
- Use 0.0.0-dev product images for testing ([#674])
- Use testing-tools 0.2.0 ([#674])
- Run as root group ([#680])

[#672]: https://github.com/stackabletech/zookeeper-operator/pull/672
[#673]: https://github.com/stackabletech/zookeeper-operator/pull/673
[#674]: https://github.com/stackabletech/zookeeper-operator/pull/674
[#675]: https://github.com/stackabletech/zookeeper-operator/pull/675
[#676]: https://github.com/stackabletech/zookeeper-operator/pull/676
[#680]: https://github.com/stackabletech/zookeeper-operator/pull/680
[#682]: https://github.com/stackabletech/zookeeper-operator/pull/682
[#689]: https://github.com/stackabletech/zookeeper-operator/pull/689
[#693]: https://github.com/stackabletech/zookeeper-operator/pull/693
[#696]: https://github.com/stackabletech/zookeeper-operator/pull/696
[#697]: https://github.com/stackabletech/zookeeper-operator/pull/697
[#698]: https://github.com/stackabletech/zookeeper-operator/pull/698
[#699]: https://github.com/stackabletech/zookeeper-operator/pull/699
[#702]: https://github.com/stackabletech/zookeeper-operator/pull/702
[#704]: https://github.com/stackabletech/zookeeper-operator/pull/704

## [23.4.0] - 2023-04-17

### Added

- Generate OLM bundle ([#645]).
- Cluster status conditions ([#658])
- Extend cluster resources for status and cluster operation (paused, stopped) ([#660]).

### Changed

- [BREAKING] Support specifying Service type.
  This enables us to later switch non-breaking to using `ListenerClasses` for the exposure of Services.
  This change is breaking, because - for security reasons - we default to the `cluster-internal` `ListenerClass`.
  If you need your cluster to be accessible from outside of Kubernetes you need to set `clusterConfig.listenerClass`
  to `external-unstable` ([#661]).
- Deploy default and support custom affinities ([#649]).
- Operator-rs: `0.36.0` -> `0.40.2` ([#660], [#663], [#665]).
- Use operator-rs `build_rbac_resources` method ([#665]).

### Fixed

- Bugfix: java heap format ([#651]).
- Fixed operator error when creating the ZNode in a different namespace than the ZookeeperCluster ([#653]).
- Avoid empty log events dated to 1970-01-01 and improve the precision of the
  log event timestamps ([#663]).

[#645]: https://github.com/stackabletech/zookeeper-operator/pull/645
[#649]: https://github.com/stackabletech/zookeeper-operator/pull/649
[#651]: https://github.com/stackabletech/zookeeper-operator/pull/651
[#653]: https://github.com/stackabletech/zookeeper-operator/pull/653
[#658]: https://github.com/stackabletech/zookeeper-operator/pull/658
[#660]: https://github.com/stackabletech/zookeeper-operator/pull/660
[#661]: https://github.com/stackabletech/zookeeper-operator/pull/661
[#663]: https://github.com/stackabletech/zookeeper-operator/pull/663
[#665]: https://github.com/stackabletech/zookeeper-operator/pull/665

## [23.1.0] - 2023-01-23

### Added

- Log aggregation added ([#588]).

[#588]: https://github.com/stackabletech/zookeeper-operator/pull/588

### Changed

- [BREAKING] Use Product image selection instead of version. `spec.version` has been replaced by `spec.image` ([#599]).
- Updated stackable image versions ([#586]).
- Operator-rs: 0.25.3 -> 0.27.1 ([#591]).
- Fixed bug where ZNode ConfigMaps were not created due to labeling issues ([#592]).
- tokio-zookeeper: 0.1.3 -> 0.2.1 ([#593]).
- Don't run init container as root and avoid chmod and chowning ([#603]).
- Fixed the RoleGroup `selector`. It was not used before. ([#611]).
- [BREAKING] Moved `spec.authentication`, `spec.tls` and `spec.logging` to `spec.clusterConfig`. Consolidated sub field names like `tls.client.secretClass` to `tls.serverSecretClass` ([#612]).
- Changes to be compatible with crate2nix ([#647]).

[#586]: https://github.com/stackabletech/zookeeper-operator/pull/586
[#591]: https://github.com/stackabletech/zookeeper-operator/pull/591
[#592]: https://github.com/stackabletech/zookeeper-operator/pull/592
[#593]: https://github.com/stackabletech/zookeeper-operator/pull/593
[#599]: https://github.com/stackabletech/zookeeper-operator/pull/599
[#603]: https://github.com/stackabletech/zookeeper-operator/pull/603
[#611]: https://github.com/stackabletech/zookeeper-operator/pull/611
[#612]: https://github.com/stackabletech/zookeeper-operator/pull/612
[#647]: https://github.com/stackabletech/zookeeper-operator/pull/647

## [0.12.0] - 2022-11-07

### Added

- Default resource requests (memory and cpu) for ZooKeeper pods ([#563]).

### Changed

- Resources associated with rolegroups that have since been removed from the ZookeeperCluster will now be deleted ([#569]).
- Operator-rs: 0.22.0 -> 0.25.3 ([#569]).

[#569]: https://github.com/stackabletech/zookeeper-operator/pull/569
[#563]: https://github.com/stackabletech/zookeeper-operator/pull/563

## [0.11.0] - 2022-09-06

### Changed

- Operator-rs: 0.21.1 -> 0.22.0 ([#516]).
- Include chart name when installing with a custom release name ([#517], [#518]).
- Fixed bug where client TLS could not be disabled ([#529]).
- Switched init container to tools image ([#533]).
- Fixed client authentication. Now only the provided secretClass is eligible. Split up tls (client/quorum) dirs into separate directories and create key/truststores in different directory ([#533]).
- Replaced python image with testing-tools image for integration tests ([#535]).

[#516]: https://github.com/stackabletech/zookeeper-operator/pull/516
[#517]: https://github.com/stackabletech/zookeeper-operator/pull/517
[#518]: https://github.com/stackabletech/zookeeper-operator/pull/518
[#529]: https://github.com/stackabletech/zookeeper-operator/pull/529
[#533]: https://github.com/stackabletech/zookeeper-operator/pull/533
[#535]: https://github.com/stackabletech/zookeeper-operator/pull/535

## [0.10.0] - 2022-06-23

### Added

- Reconciliation errors are now reported as Kubernetes events ([#408]).
- Use cli argument `watch-namespace` / env var `WATCH_NAMESPACE` to specify
  a single namespace to watch ([#434]).
- Support for ZooKeeper 3.8.0 added ([#464]).
- Integration tests for all supported ZooKeeper versions added ([#464]).
- TLS encryption and authentication support for quorum and client ([#479]).
- PVCs for data storage, cpu and memory limits are now configurable ([#490]).
- OpenShift compatibility: use custom service account and cluster role for product pods ([#505]).

### Changed

- Operator-rs: 0.10.0 -> 0.21.1 ([#408], [#431], [#434], [#454], [#479], [#490]).
- [BREAKING] Specifying the product version has been changed to adhere to [ADR018](https://docs.stackable.tech/home/contributor/adr/ADR018-product_image_versioning.html) instead of just specifying the product version you will now have to add the Stackable image version as well, so `version: 3.5.8` becomes (for example) `version: 3.5.8-stackable0.1.0` ([#487])

[#408]: https://github.com/stackabletech/zookeeper-operator/pull/408
[#431]: https://github.com/stackabletech/zookeeper-operator/pull/431
[#434]: https://github.com/stackabletech/zookeeper-operator/pull/434
[#454]: https://github.com/stackabletech/zookeeper-operator/pull/454
[#464]: https://github.com/stackabletech/zookeeper-operator/pull/464
[#479]: https://github.com/stackabletech/zookeeper-operator/pull/479
[#487]: https://github.com/stackabletech/zookeeper-operator/pull/487
[#490]: https://github.com/stackabletech/zookeeper-operator/pull/490
[#505]: https://github.com/stackabletech/zookeeper-operator/pull/505

## [0.9.0] - 2022-02-14

### Added

- Enabled Prometheus scraping ([#380]).
- ZookeeperZnode.spec.clusterRef.namespace now defaults to .metadata.namespace ([#382]).
- PodSecurityContext.fsGroup to allow write access to mounted volumes ([#406]).
- Added `ZOOKEEPER_HOSTS` and `ZOOKEEPER_CHROOT` to discovery config maps,
  for clients that do not support the composite connection string ([#421]).

### Changed

- Shut down gracefully ([#338]).
- Fixed ACL incompatibility with certain managed K8s providers ([#340]).
- Operator-rs: 0.6.0 -> 0.10.0 ([#352], [#383]).
- Cleanup for `ZookeeperZnode` now succeeds if the linked `ZookeeperCluster` was already deleted ([#384]).

[#338]: https://github.com/stackabletech/zookeeper-operator/pull/338
[#340]: https://github.com/stackabletech/zookeeper-operator/pull/340
[#352]: https://github.com/stackabletech/zookeeper-operator/pull/352
[#380]: https://github.com/stackabletech/zookeeper-operator/pull/380
[#382]: https://github.com/stackabletech/zookeeper-operator/pull/382
[#383]: https://github.com/stackabletech/zookeeper-operator/pull/383
[#384]: https://github.com/stackabletech/zookeeper-operator/pull/384
[#406]: https://github.com/stackabletech/zookeeper-operator/pull/406
[#421]: https://github.com/stackabletech/zookeeper-operator/pull/421

## [0.8.0] - 2021-12-22

## [0.7.0] - 2021-12-20

### Changed

- Migrated to StatefulSet rather than direct Pod management ([#263]).
- Migrated to PersistentVolumeClaim rather than manual sticky scheduling ([#263]).

[#263]: https://github.com/stackabletech/zookeeper-operator/pull/263

## [0.6.0] - 2021-12-06

## [0.5.0] - 2021-11-12

### Changed

- `operator-rs` `0.3.0` → `0.4.0` ([#255]).
- Adapted pod image and container command to docker image ([#255]).
- Adapted documentation to represent new workflow with docker images ([#255]).

[#255]: https://github.com/stackabletech/zookeeper-operator/pull/255

## [0.4.1] - 2021-10-27

### Added

- `process_command` to reconcile loop for command handling ([#223]).
- `rust/crd/lib/command.rs` for command CRDs
- Trait implementations for command handling for the cluster and status ([#223]):
  - `HasCurrentCommand` to manipulate the current_command in the status
  - `HasClusterExecutionStatus` to access cluster_execution_status in the status
  - `HasRoleRestartOrder` to determine the restart order of different roles
  - `HasCommands` to provide all supported commands like Restart, Start, Stop ...
  - `CanBeRolling` to perform a rolling restart
  - `HasRoles` to run a command only on a subset of roles
- Generated CRDs for Restart, Start, Stop ([#223]).
- Example custom resources for Restart, Start, Stop ([#223]).

### Changed

- Switched to operator-rs tag 0.3.0 ([#251])
- Use `identity::LabeledPodIdentityFactory` to generate pod ids. ([#217])
- Fix `ZookeeperCluster` conditions overwriting each other ([#228])
- BREAKING: renamed crd/util.rs to crd/discovery.rs ([#230]).

### Fixed

- Fixed a bug where `wait_until_crds_present` only reacted to the main CRD, not the commands ([#251]).
- The ZooKeeper discovery now correctly uses the "client" container port from the pod instead of defaulting to 2181 which will only work if the default port is used ([#230]).

[#251]: https://github.com/stackabletech/zookeeper-operator/pull/251
[#230]: https://github.com/stackabletech/zookeeper-operator/pull/230
[#223]: https://github.com/stackabletech/zookeeper-operator/pull/223
[#217]: https://github.com/stackabletech/zookeeper-operator/pull/217
[#228]: https://github.com/stackabletech/zookeeper-operator/pull/228

## [0.4.0] - 2021-09-21

### Changed

- `kube-rs`: `0.59` → `0.60` ([#214]).
- `k8s-openapi` features: `v1_21` → `v1_22` ([#214]).

[#214]: https://github.com/stackabletech/zookeeper-operator/pull/214

## [0.3.0] - 2021-09-20

### Added

- Added versioning code from operator-rs for up and downgrades ([#210]).
- Added `ProductVersion` to status ([#210]).
- Added `PodToNodeMapping` to status ([#209]).

### Changed

- Using scheduler with history from operator-rs instead of random node selection([#209]).

### Removed

- Code for version handling ([#210]).
- Removed `current_version` and `target_version` from cluster status ([#210]).
- Removed `assign_ids`, `read_pod_information` and anything id related which is now covered by the scheduler ([#209]).
- Removed warning for replicas and node id problems from docs ([#209]).
- Set right yaml indentation for the usage examples in docs ([#209]).

[#209]: https://github.com/stackabletech/zookeeper-operator/pull/209
[#210]: https://github.com/stackabletech/zookeeper-operator/pull/210

## [0.2.0] - 2021-09-14

### Changed

- **Breaking:** Repository structure was changed and the -server crate renamed to -binary. As part of this change the -server suffix was removed from both the package name for os packages and the name of the executable ([#197]).

[#197]: https://github.com/stackabletech/zookeeper-operator/pull/197

## [0.1.0] - 2021.09.07

### Added

- Initial release
