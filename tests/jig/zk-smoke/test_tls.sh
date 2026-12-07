#!/usr/bin/env bash
# Usage: test_tls.sh <server> <check>
#   plaintext            connects without TLS
#   server-cert          connects over TLS with the server_tls keystore as client certificate
#   without-cert         ... as a TLS client without a certificate
#   untrusted-cert       ... with a certificate from a CA named like the one the servers trust
#
# Runs inside the zookeeper container, and every TLS check trusts the servers through the
# server_tls truststore, so a TLS check that fails is refused by the servers, not by the client.
# `without-cert` and `untrusted-cert` are refusals, and the step's `rejected:` names the alert the
# servers send; `server-cert` is their control.
#
# Ported from zookeeper-operator tests/templates/kuttl/smoke/test_tls.sh.j2. Upstream's refusal
# presents the quorum keystore together with the quorum truststore, which does not trust the client
# port's certificate, so the client gives up before the servers see a certificate, and the check
# passes with client authentication off.
set -euo pipefail

server=$1
check=$2

tls=/stackable/server_tls
dir=$(mktemp -d)
trap 'rm -rf "$dir"' EXIT

# Anything inherited from the environment would quietly change what is being tested.
unset CLIENT_JVMFLAGS

# secret-operator writes the stores with an empty password.
tls_flags() {
  local keystore=$1 password=${2:-}
  echo "-Dzookeeper.clientCnxnSocket=org.apache.zookeeper.ClientCnxnSocketNetty
-Dzookeeper.client.secure=true
-Dzookeeper.ssl.trustStore.location=$tls/truststore.p12
-Dzookeeper.ssl.trustStore.password="
  if [[ -n $keystore ]]; then
    echo "-Dzookeeper.ssl.keyStore.location=$keystore
-Dzookeeper.ssl.keyStore.password=$password"
  fi
}

connect() {
  /stackable/zookeeper/bin/zkCli.sh -server "$server" ls / 2>&1
}

case $check in
  plaintext)
    connect
    ;;
  server-cert)
    CLIENT_JVMFLAGS=$(tls_flags "$tls/keystore.p12") connect
    ;;
  without-cert)
    CLIENT_JVMFLAGS=$(tls_flags "") connect
    ;;
  untrusted-cert)
    # The client only sends a certificate whose issuer is named in the servers' certificate request,
    # so a self-signed one is never sent and the servers refuse a missing certificate instead. Every
    # SecretClass CA has the same name, so a CA with that name is also what a certificate from
    # another SecretClass looks like.
    ca_name=$(keytool -list -v -keystore "$tls/truststore.p12" -storepass "" 2>/dev/null | sed -n 's/^Owner: //p' | head -1)
    [[ -n $ca_name ]] || { echo "no CA in $tls/truststore.p12" >&2; exit 1; }
    keystore=$dir/untrusted.p12
    keytool_quiet() { keytool "$@" -keystore "$keystore" -storepass changeit 2>/dev/null; }
    keytool_quiet -genkeypair -alias ca -keyalg RSA -keysize 2048 -dname "$ca_name" -ext bc:c -validity 2 -storetype PKCS12 >/dev/null
    keytool_quiet -genkeypair -alias client -keyalg RSA -keysize 2048 -dname "CN=untrusted" -validity 2 >/dev/null
    keytool_quiet -certreq -alias client | keytool_quiet -gencert -alias ca -validity 2 -rfc > "$dir/chain.crt"
    keytool_quiet -exportcert -alias ca -rfc >> "$dir/chain.crt"
    keytool_quiet -importcert -alias client -file "$dir/chain.crt" -noprompt >/dev/null
    keytool_quiet -delete -alias ca
    CLIENT_JVMFLAGS=$(tls_flags "$keystore" changeit) connect
    ;;
  *)
    echo "unknown check: $check" >&2
    exit 2
    ;;
esac
