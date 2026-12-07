#!/usr/bin/env bash
# Usage: test_durability.sh write|verify <host:port>
#
# Runs inside a zookeeper container. Asserts that ZooKeeper's data survives the cluster being
# stopped and started again, which is the only thing that proves it writes to its PersistentVolume.
#
# `running-assert.yaml` asserts the PVC is Bound at 1Gi. A dataDir pointed at the container's
# ephemeral layer would bind that PVC, pass that assertion, serve clients happily, and lose
# everything on the first restart, so `Bound` says a volume exists, not that anything is in it.
#
# Split into two subcommands rather than one script because the two halves belong at different points
# in the DAG: write while the cluster is up, verify after it has been stopped, paused and restarted.

# No -e: the checks are explicit and report their own failures.
set -uo pipefail

MODE="$1"
SERVER="$2"
PROBE="/durability-probe"
VALUE="written-before-the-stop"

zk() {
  /stackable/zookeeper/bin/zkCli.sh -server "${SERVER}" "$@" 2>&1
}

case "${MODE}" in
  write)
    # Idempotent so the script can be run by hand against a cluster that already has the probe.
    zk delete "${PROBE}" >/dev/null 2>&1

    if ! output=$(zk create "${PROBE}" "${VALUE}"); then
      echo "[ERROR] could not create ${PROBE}"
      echo "${output}"
      exit 1
    fi
    # A create returns once the transaction is committed to the log, so there is nothing to flush
    # afterwards: if the log is on the PVC, it is on the PVC now.
    echo "[SUCCESS] wrote ${PROBE} before the cluster is stopped"
    ;;

  verify)
    if ! output=$(zk get "${PROBE}"); then
      echo "[ERROR] ${PROBE} is gone after the restart: ZooKeeper did not keep its data"
      echo "        the dataDir is not on the PersistentVolume, or the volume was replaced"
      echo "${output}"
      exit 1
    fi

    if ! grep -qxF "${VALUE}" <<<"${output}"; then
      echo "[ERROR] ${PROBE} survived but its value did not: expected '${VALUE}'"
      echo "${output}"
      exit 1
    fi
    echo "[SUCCESS] ${PROBE} survived stop, pause and restart with its value intact"
    ;;

  *)
    echo "usage: $0 write|verify <host:port>"
    exit 2
    ;;
esac
