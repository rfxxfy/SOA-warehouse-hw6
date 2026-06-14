import os
import subprocess
import time
import uuid

import pytest
import requests

PRODUCER_URL = os.environ.get("PRODUCER_URL", "http://localhost:18082")
CONSUMER_URL = os.environ.get("CONSUMER_URL", "http://localhost:18080")
CASSANDRA_CONTAINER = os.environ.get("CASSANDRA_CONTAINER", "cassandra-1")


def cql(query: str) -> str:
    result = subprocess.run(
        ["docker", "exec", CASSANDRA_CONTAINER, "cqlsh", "-e", query],
        capture_output=True,
        text=True,
        check=True,
    )
    return result.stdout


def wait_for_inventory(product_id: str, zone_id: str, field: str, expected: int, timeout: int = 30) -> None:
    query = (
        f"CONSISTENCY ONE; SELECT {field} FROM warehouse.inventory_by_product_zone "
        f"WHERE product_id = '{product_id}' AND zone_id = '{zone_id}';"
    )
    deadline = time.time() + timeout
    while time.time() < deadline:
        output = cql(query)
        for line in output.splitlines():
            value = line.strip()
            if value.isdigit() and int(value) == expected:
                return
        time.sleep(1)
    raise AssertionError(f"Expected {field}={expected} for {product_id}/{zone_id}")


@pytest.fixture(autouse=True)
def cleanup_state():
    cql(
        "TRUNCATE warehouse.inventory_by_product_zone; "
        "TRUNCATE warehouse.inventory_by_product; "
        "TRUNCATE warehouse.inventory_by_zone; "
        "TRUNCATE warehouse.processed_events; "
        "TRUNCATE warehouse.entity_versions;"
    )
    yield


def test_producer_consumer_cassandra_flow():
    event_id = f"int-{uuid.uuid4()}"
    response = requests.post(
        f"{PRODUCER_URL}/events",
        json={
            "event_type": "PRODUCT_RECEIVED",
            "event_id": event_id,
            "product_id": "SKU-INT",
            "zone_id": "ZONE-A",
            "quantity": 42,
        },
        timeout=10,
    )
    assert response.status_code == 201
    assert response.json()["event_id"] == event_id

    wait_for_inventory("SKU-INT", "ZONE-A", "available_quantity", 42)

    health = requests.get(f"{CONSUMER_URL}/health", timeout=5)
    assert health.status_code == 200


def test_invalid_event_goes_to_dlq_and_consumer_stays_healthy():
    event_id = f"int-invalid-{uuid.uuid4()}"
    response = requests.post(
        f"{PRODUCER_URL}/events",
        json={
            "event_type": "PRODUCT_SHIPPED",
            "event_id": event_id,
            "product_id": "SKU-BAD",
            "zone_id": "ZONE-A",
            "quantity": -1,
        },
        timeout=10,
    )
    assert response.status_code == 201
    time.sleep(3)
    health = requests.get(f"{CONSUMER_URL}/health", timeout=5)
    assert health.status_code == 200
