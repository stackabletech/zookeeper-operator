#!/usr/bin/env bash
# Usage: znode.sh <host:port[chroot]> create <path> <value>
#        znode.sh <host:port[chroot]> get <path> <value>
#        znode.sh <host:port[chroot]> exists <path>
#
# Runs zkCli.sh in a ZooKeeper container. `get` passes when <path> reads back as <value>, and fails
# with "no znode at <path>" when ZooKeeper has nothing there, which is the text the case's refusals
# claim. `exists` passes when <path> is there, whatever it holds, and fails with the same text when
# it is not, so a missing znode is never confused with a failed lookup: any other failure says
# something else. Plaintext against the secure port works because the operator sets
# client.portUnification=true.
#
# -waitforconnection makes zkCli retry the connection for up to its 30s timeout before it runs the
# command. Without it a single refused connection, such as a Service that does not route to a
# freshly Ready pod yet, fails the command with ConnectionLoss.
set -uo pipefail

server=$1
action=$2
path=$3
value=${4:-}

case "$action" in
create)
  if ! output=$(/stackable/zookeeper/bin/zkCli.sh -server "$server" -waitforconnection create "$path" "$value" 2>&1); then
    echo "$output"
    echo "could not create $path through $server"
    exit 1
  fi
  echo "created $path through $server"
  ;;
get)
  output=$(/stackable/zookeeper/bin/zkCli.sh -server "$server" -waitforconnection get "$path" 2>&1)
  if grep -qxF "$value" <<<"$output"; then
    echo "$path reads '$value' through $server"
    exit 0
  fi
  echo "$output"
  if grep -qE "Node does not exist|NoNode" <<<"$output"; then
    echo "no znode at $path through $server"
  else
    echo "$path did not read back as '$value' through $server"
  fi
  exit 1
  ;;
exists)
  output=$(/stackable/zookeeper/bin/zkCli.sh -server "$server" -waitforconnection stat "$path" 2>&1)
  if grep -q "cZxid" <<<"$output"; then
    echo "$path exists through $server"
    exit 0
  fi
  echo "$output"
  if grep -qE "Node does not exist|NoNode" <<<"$output"; then
    echo "no znode at $path through $server"
  else
    echo "could not tell whether $path exists through $server"
  fi
  exit 1
  ;;
*)
  echo "unknown action $action"
  exit 2
  ;;
esac
