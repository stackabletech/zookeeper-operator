#!/usr/bin/env python3
import argparse
import socket
import sys
import time

import requests

sys.tracebacklimit = 0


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


ADMIN_SERVER_PORT = 8080


def fqdn(host):
    return host.replace("http://", "", 1)


def check_admin_server_closed(hosts):
    """Assert that nothing listens on the AdminServer port, which the operator disables.

    Runs after a check that reached the servers, so a refused connection is their answer.
    Any other error fails the test.
    """
    for host in hosts:
        try:
            socket.create_connection((fqdn(host), ADMIN_SERVER_PORT), timeout=5).close()
        except ConnectionRefusedError:
            continue
        print("Error for [" + fqdn(host) + "]: the AdminServer accepts connections")
        sys.exit(-1)


def check_monitoring(hosts):
    for host in hosts:
        # test for the jmx exporter metrics
        url = host + ":9505"
        response = try_get(url)

        if not response.ok:
            print("Error for [" + url + "]: could not access monitoring")
            sys.exit(-1)

        # test for the native metrics
        url = host + ":7000/metrics"
        response = try_get(url)

        if response.ok:
            # arbitrary metric was chosen to test if metrics are present in the response
            if "quorum_size" not in response.text:
                print("Error for [" + url + "]: missing metrics")
                sys.exit(-1)
        else:
            print("Error for [" + url + "]: could not access monitoring")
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

    check_monitoring(hosts)
    check_admin_server_closed(hosts)

    print("Test successful!")
