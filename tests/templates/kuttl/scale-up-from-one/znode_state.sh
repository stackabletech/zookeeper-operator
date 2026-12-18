#!/usr/bin/env bash
# Usage: znode_state.sh <namespace> <path>
#
# Prints "exists" or "missing" for the ZNode at <path>, and fails if zkCli.sh gives neither
# answer (e.g. because ZooKeeper could not be reached), so that a missing ZNode is never confused
# with a failed lookup.
set -uo pipefail

OUTPUT=$(bash "$(dirname "$0")/zk_cli.sh" "$1" stat "$2")

if grep -q "cZxid" <<< "$OUTPUT"; then
  echo exists
elif grep -q "Node does not exist" <<< "$OUTPUT"; then
  echo missing
else
  echo "[ERROR] Could not determine the state of ZNode $2:" >&2
  echo "$OUTPUT" >&2
  exit 1
fi
