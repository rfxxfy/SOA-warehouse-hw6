import os
import subprocess
import sys

import pytest
import requests

PRODUCER_URL = os.environ.get("PRODUCER_URL", "http://localhost:18082")
CONSUMER_URL = os.environ.get("CONSUMER_URL", "http://localhost:18080")
CASSANDRA_CONTAINER = os.environ.get("CASSANDRA_CONTAINER", "cassandra-1")
E2E_SCRIPT = os.path.join(os.path.dirname(__file__), "..", "..", "scripts", "e2e_test.sh")


def test_health_endpoints():
    producer = requests.get(f"{PRODUCER_URL}/health", timeout=5)
    consumer = requests.get(f"{CONSUMER_URL}/health", timeout=5)
    assert producer.status_code == 200
    assert consumer.status_code == 200


def test_metrics_endpoints_expose_prometheus_metrics():
    producer_metrics = requests.get(f"{PRODUCER_URL}/metrics", timeout=5).text
    consumer_metrics = requests.get(f"{CONSUMER_URL}/metrics", timeout=5).text
    assert "http_requests_total" in producer_metrics
    assert "http_requests_total" in consumer_metrics
    assert "events_processed_total" in consumer_metrics


def test_full_e2e_shell_scenario():
    env = os.environ.copy()
    env["PRODUCER_URL"] = PRODUCER_URL
    env["CONSUMER_URL"] = CONSUMER_URL
    env["CASSANDRA_CONTAINER"] = CASSANDRA_CONTAINER
    result = subprocess.run(["bash", E2E_SCRIPT], env=env, check=False)
    assert result.returncode == 0, "E2E shell script failed"
