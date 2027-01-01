#!/usr/bin/env bash
# Usage: zk_cli.sh <namespace> <zkCli.sh command...>
#
# Runs one zkCli.sh command inside the ZooKeeper server Pod and prints its output.
set -euo pipefail

NAMESPACE=$1
shift

# The script is single-quoted on purpose: it must be expanded by the shell inside the Pod, where
# zoo.cfg exists, not by the local one.
# shellcheck disable=SC2016
kubectl exec -n "$NAMESPACE" test-zk-server-default-0 -c zookeeper -- bash -c '
  PORT=$(grep "^clientPort=" /stackable/rwconfig/zoo.cfg | cut -d= -f2)
  /stackable/zookeeper/bin/zkCli.sh -server "localhost:${PORT}" "$@" 2>&1
' zk_cli "$@"
