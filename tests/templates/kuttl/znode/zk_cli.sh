#!/usr/bin/env bash
# Usage: zk_cli.sh <namespace> <zkCli.sh command...>
#
# Runs one zkCli.sh command inside the ZooKeeper server Pod and prints its output.
set -euo pipefail

NAMESPACE=$1
shift

kubectl exec -n "$NAMESPACE" test-zk-server-default-0 -c zookeeper -- bash -c '
  PORT=$(grep "^clientPort=" /stackable/rwconfig/zoo.cfg | cut -d= -f2)
  /stackable/zookeeper/bin/zkCli.sh -server "localhost:${PORT}" "$@" 2>&1
' zk_cli "$@"
