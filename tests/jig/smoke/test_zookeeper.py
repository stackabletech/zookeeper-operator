#!/usr/bin/env python3
import argparse
import socket
import sys
import time

import requests


def print_request_error_and_sleep(message, err, retry_count):
    print("[" + str(retry_count) + "] " + message, err)
    time.sleep(5)


def try_get(url):
    retries = 3
    for i in range(retries):
        try:
            r = requests.get(url, timeout=5)
            r.raise_for_status()
            return r
        except requests.exceptions.HTTPError as errh:
            print_request_error_and_sleep("Http Error: ", errh, i)
        except requests.exceptions.ConnectionError as errc:
            print_request_error_and_sleep("Error Connecting: ", errc, i)
        except requests.exceptions.Timeout as errt:
            print_request_error_and_sleep("Timeout Error: ", errt, i)
        except requests.exceptions.RequestException as err:
            print_request_error_and_sleep("Error: ", err, i)

    sys.exit(-1)


# ZooKeeper listens for clients on 2282 with TLS, where it also accepts plaintext connections
# (`client.portUnification`, as the operator's readiness probe uses it), and on 2181 without TLS.
CLIENT_PORTS = [2282, 2181]
ADMIN_SERVER_PORT = 8080


def fqdn(host):
    return host.replace("http://", "", 1)


def srvr_mode(host):
    """The mode the server reports to the `srvr` four-letter command on its client port."""
    for port in CLIENT_PORTS:
        for retry_count in range(3):
            try:
                with socket.create_connection((fqdn(host), port), timeout=5) as sock:
                    sock.sendall(b"srvr")
                    response = b""
                    chunk = sock.recv(4096)
                    while chunk:
                        response += chunk
                        chunk = sock.recv(4096)
            except ConnectionRefusedError:
                # Nothing listens on this port, try the next one.
                break
            except OSError as err:
                print_request_error_and_sleep("Error: ", err, retry_count)
                continue
            for line in response.decode().splitlines():
                if line.startswith("Mode: "):
                    return line[len("Mode: ") :]
            print("Error for [" + fqdn(host) + "]: no Mode in " + repr(response))
            sys.exit(-1)
    print("Error for [" + fqdn(host) + "]: no client port answered srvr")
    sys.exit(-1)


def check_admin_server_closed(hosts):
    """Assert that nothing listens on the AdminServer port, which the operator disables.

    Runs after a check on the client port, so the servers are known to be reachable and a
    refused connection is their answer, not a network problem. Any other error fails the test.
    """
    for host in hosts:
        try:
            socket.create_connection((fqdn(host), ADMIN_SERVER_PORT), timeout=5).close()
        except ConnectionRefusedError:
            continue
        print(
            "Error for ["
            + fqdn(host)
            + ":"
            + str(ADMIN_SERVER_PORT)
            + "]: the AdminServer accepts connections"
        )
        sys.exit(-1)


def metric_value(text, name):
    """The value of a Prometheus metric, or None if it is not in the response.

    Reading the value rather than grepping for the name: `quorum_size` appears in the response
    body as part of its own HELP and TYPE lines, so a substring test passes on a server whose
    quorum is 1.
    """
    for line in text.splitlines():
        if line.startswith(name + " "):
            return float(line.split()[1])
    return None


def check_monitoring(hosts):
    for host in hosts:
        # The jmx exporter. Note the path: ":9505" on its own serves the exporter's HTML landing
        # page, which answers 200 while containing no metrics at all, so asserting the status code
        # of the bare port tests that a web server is running and nothing about monitoring.
        url = host + ":9505/metrics"
        response = try_get(url)

        if not response.ok:
            print("Error for [" + url + "]: could not access monitoring")
            sys.exit(-1)

        # An exporter that starts but exports nothing is the failure worth catching, and it is
        # indistinguishable from a healthy one by status code alone.
        heap = metric_value(response.text, 'jvm_memory_max_bytes{area="heap"}')
        if heap is None or heap <= 0:
            print("Error for [" + url + "]: no JVM heap metric, got " + str(heap))
            sys.exit(-1)

        # test for the native metrics
        url = host + ":7000/metrics"
        response = try_get(url)

        if response.ok:
            quorum_size = metric_value(response.text, "quorum_size")
            if quorum_size != len(hosts):
                print(
                    "Error for ["
                    + url
                    + "]: quorum_size is "
                    + str(quorum_size)
                    + ", expected "
                    + str(len(hosts))
                )
                sys.exit(-1)
        else:
            print("Error for [" + url + "]: could not access monitoring")
            sys.exit(-1)


def check_quorum(hosts):
    """Assert the servers formed one ensemble: exactly one leader and the rest followers.

    A server answers on its client port whether it is in a quorum or came up standalone, so
    without this the suite passes on three servers that never found each other,
    which is also what makes it a test of `myidOffset`, since colliding myids are one way the
    ensemble fails to form.
    """
    states = {}
    for host in hosts:
        states[host] = srvr_mode(host)

    leaders = [host for host, state in states.items() if state == "leader"]
    followers = [host for host, state in states.items() if state == "follower"]

    if len(leaders) != 1 or len(followers) != len(hosts) - 1:
        print(
            "Error: expected 1 leader and "
            + str(len(hosts) - 1)
            + " followers, got "
            + str(states)
        )
        sys.exit(-1)


if __name__ == "__main__":
    all_args = argparse.ArgumentParser(description="Test ZooKeeper.")
    all_args.add_argument(
        "-n", "--namespace", help="The namespace to run in", required=True
    )
    args = vars(all_args.parse_args())
    namespace = args["namespace"]

    # Pod FQDNs via the headless service. Note: Metrics will still be accessible
    # even though they are exposed on a different service. ie:
    # test-zk-server-primary-mertrics.{namespace}.svc.cluster.local
    host_primary_0 = f"http://test-zk-server-primary-0.test-zk-server-primary-headless.{namespace}.svc.cluster.local"
    host_primary_1 = f"http://test-zk-server-primary-1.test-zk-server-primary-headless.{namespace}.svc.cluster.local"
    host_secondary = f"http://test-zk-server-secondary-0.test-zk-server-secondary-headless.{namespace}.svc.cluster.local"

    hosts = [host_primary_0, host_primary_1, host_secondary]

    check_quorum(hosts)
    check_admin_server_closed(hosts)
    check_monitoring(hosts)

    print("Test successful!")
