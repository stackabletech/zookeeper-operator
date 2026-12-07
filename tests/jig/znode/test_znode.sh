#!/usr/bin/env bash
# Usage: test_znode.sh <host:port> <chroot-a> <chroot-b>
#
# Runs inside a zookeeper container. Asserts that a ZookeeperZnode's chroot is a real boundary in the
# ZooKeeper tree rather than a string in a ConfigMap. The `znode` case already checks that the
# discovery ConfigMap tracks status.znodePath, which tests the operator's plumbing and nothing about
# ZooKeeper: a chroot the operator never created, or one every client ignored, would pass it.
#
#   1. a client using znode A's connection string writes and reads back
#   2. that write is visible at <chroot-a>/probe on a connection with *no* chroot, which is what
#      proves the client was rooted where the ConfigMap said rather than somewhere else
#   3. znode B cannot see it: two znodes sharing one cluster are isolated, which is the property
#      every Stackable product consuming ZooKeeper depends on
#
# Plaintext against the secure port is deliberate: the operator sets client.portUnification=true, so
# this needs no TLS material and stays readable. TLS is zk-smoke's test_tls.sh.

# No -e: every check below is explicit, and one of them expects a non-zero exit.
set -uo pipefail

SERVER="$1"
CHROOT_A="$2"
CHROOT_B="$3"
VALUE="chroot-is-real"

zk() {
  /stackable/zookeeper/bin/zkCli.sh -server "$1" "${@:2}" 2>&1
}

echo "Testing znode behaviour against ${SERVER}"
echo "  znode A chroot: ${CHROOT_A}"
echo "  znode B chroot: ${CHROOT_B}"

# If the operator handed both znodes the same chroot there is nothing to isolate, and every check
# below would pass while the property under test was broken.
if [[ "${CHROOT_A}" == "${CHROOT_B}" ]]; then
  echo "[ERROR] both znodes report chroot ${CHROOT_A}; they are not separate"
  exit 1
fi

# Idempotent so this can be run by hand twice against the same cluster, which is the point of it
# being a plain script. A fresh namespace per run means the test itself never needs it.
zk "${SERVER}${CHROOT_A}" delete /probe >/dev/null 2>&1

if ! output=$(zk "${SERVER}${CHROOT_A}" create /probe "${VALUE}"); then
  echo "[ERROR] could not create /probe through znode A's connection string"
  echo "${output}"
  exit 1
fi

if ! zk "${SERVER}${CHROOT_A}" get /probe | grep -qxF "${VALUE}"; then
  echo "[ERROR] /probe did not read back as '${VALUE}' through znode A"
  echo "$(zk "${SERVER}${CHROOT_A}" get /probe)"
  exit 1
fi
echo "[SUCCESS] a client using znode A's connection string round-trips data"

# The claim that makes this a behaviour test: the same data at the absolute path, on a connection
# with no chroot at all. Without this, a chroot that was silently ignored would still pass check 1.
if ! zk "${SERVER}" get "${CHROOT_A}/probe" | grep -qxF "${VALUE}"; then
  echo "[ERROR] ${CHROOT_A}/probe is absent on a connection with no chroot"
  echo "  the client did not land where the discovery ConfigMap said it would"
  exit 1
fi
echo "[SUCCESS] the write landed at ${CHROOT_A}/probe in the global tree"

# Control for the isolation check. If B's connection is simply broken, the `get` below fails for the
# wrong reason and the test passes by accident, which is how upstream's test_tls.sh passed for
# years. Prove the connection works before concluding anything from a failure on it.
if ! output=$(zk "${SERVER}${CHROOT_B}" ls /); then
  echo "[ERROR] cannot connect through znode B's connection string, so the isolation check below"
  echo "        would prove nothing"
  echo "${output}"
  exit 1
fi

if output=$(zk "${SERVER}${CHROOT_B}" get /probe); then
  echo "[ERROR] znode B can read znode A's data: the znodes are not isolated"
  echo "${output}"
  exit 1
fi
echo "[SUCCESS] znode B cannot see znode A's data at the same relative path"

# Stronger than the check above, which only says the two chroots do not collide at /probe. A chroot
# has to *confine*: naming A's path explicitly through B's connection must not escape either, because
# under B's chroot that path resolves to ${CHROOT_B}${CHROOT_A}/probe and cannot exist.
if output=$(zk "${SERVER}${CHROOT_B}" get "${CHROOT_A}/probe"); then
  echo "[ERROR] znode B reached znode A's subtree by naming it: ${CHROOT_A}/probe"
  echo "        the chroot separates but does not confine"
  echo "${output}"
  exit 1
fi
echo "[SUCCESS] znode B cannot escape its chroot to reach it either"

echo "All znode behaviour tests passed"
