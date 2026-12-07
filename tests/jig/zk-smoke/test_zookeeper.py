#!/usr/bin/env python3
import argparse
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


def check_ruok(hosts):
    cmd_ruok = "ruok"

    for host in hosts:
        url = host + ":8080/commands/" + cmd_ruok
        response = try_get(url).json()

        if (
            "command" in response
            and response["command"] == cmd_ruok
            and "error" in response
            and response["error"] is None
        ):
            continue
        else:
            print(
                "Error["
                + cmd_ruok
                + "] for ["
                + url
                + "]: received "
                + str(response)
                + " - expected {'command': 'ruok', 'error': None} "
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

    Not upstream. `ruok` answers the same way whether a server is in a quorum or came up
    standalone, so without this the suite passes on three servers that never found each other,
    which is also what makes it a test of `myidOffset`, since colliding myids are one way the
    ensemble fails to form.
    """
    states = {}
    for host in hosts:
        url = host + ":8080/commands/stat"
        response = try_get(url).json()
        state = response.get("server_stats", {}).get("server_state")
        if state is None:
            print(
                "Error for ["
                + url
                + "]: no server_stats.server_state in "
                + str(response)
            )
            sys.exit(-1)
        states[host] = state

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

    check_ruok(hosts)
    check_quorum(hosts)
    check_monitoring(hosts)

    print("Test successful!")
