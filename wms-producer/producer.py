from __future__ import annotations

import json
import os
import threading
import time
import uuid
from datetime import datetime, timezone

from confluent_kafka import Producer
from confluent_kafka.schema_registry import SchemaRegistryClient
from confluent_kafka.schema_registry.avro import AvroSerializer
from confluent_kafka.serialization import MessageField, SerializationContext
from flask import Flask, jsonify, request
from prometheus_client import CONTENT_TYPE_LATEST, generate_latest

from http_metrics import register_http_metrics

app = Flask(__name__)
register_http_metrics(app)

WAREHOUSE_EVENT_SCHEMA = None
serializer = None
producer = None
topic = os.environ.get("KAFKA_TOPIC", "warehouse-events")


def load_latest_schema() -> str:
    client = SchemaRegistryClient({"url": os.environ["SCHEMA_REGISTRY_URL"]})
    latest = client.get_latest_version("warehouse-events-value")
    return latest.schema.schema_str


def init_kafka() -> None:
    global WAREHOUSE_EVENT_SCHEMA, serializer, producer
    WAREHOUSE_EVENT_SCHEMA = load_latest_schema()
    schema_registry = SchemaRegistryClient({"url": os.environ["SCHEMA_REGISTRY_URL"]})
    serializer = AvroSerializer(
        schema_registry_client=schema_registry,
        schema_str=WAREHOUSE_EVENT_SCHEMA,
        to_dict=lambda event, ctx: event,
    )
    producer = Producer({"bootstrap.servers": os.environ["KAFKA_BOOTSTRAP"]})


def partition_key(event: dict) -> bytes:
    if event.get("product_id"):
        return event["product_id"].encode("utf-8")
    if event.get("order_id"):
        return event["order_id"].encode("utf-8")
    return event["event_id"].encode("utf-8")


def publish_event(event: dict) -> None:
    assert serializer is not None and producer is not None
    ctx = SerializationContext(topic, MessageField.VALUE)
    payload = serializer(event, ctx)
    producer.produce(topic, value=payload, key=partition_key(event))
    producer.flush()


def make_event(
    event_type: str,
    *,
    event_id: str | None = None,
    timestamp_ms: int | None = None,
    **fields,
) -> dict:
    event = {
        "event_id": event_id or str(uuid.uuid4()),
        "event_type": event_type,
        "timestamp": timestamp_ms or int(datetime.now(timezone.utc).timestamp() * 1000),
        "product_id": None,
        "zone_id": None,
        "from_zone_id": None,
        "to_zone_id": None,
        "quantity": None,
        "counted_quantity": None,
        "order_id": None,
        "order_items": None,
        "supplier_id": None,
    }
    event.update(fields)
    return event


@app.route("/metrics")
def metrics():
    return generate_latest(), 200, {"Content-Type": CONTENT_TYPE_LATEST}


@app.route("/health")
def health():
    return jsonify({"status": "ok"})


@app.route("/events", methods=["POST"])
def send_event():
    payload = request.get_json(force=True)
    event_type = payload.pop("event_type")
    event = make_event(event_type, **payload)
    publish_event(event)
    return jsonify(event), 201


@app.route("/demo/start", methods=["POST"])
def start_demo():
    return jsonify({"status": "demo disabled, use POST /events"})


def main() -> None:
    for _ in range(30):
        try:
            init_kafka()
            break
        except Exception:
            time.sleep(2)
    else:
        raise RuntimeError("Failed to initialize Kafka producer")

    port = int(os.environ.get("PORT", "8082"))
    app.run(host="0.0.0.0", port=port, threaded=True)


if __name__ == "__main__":
    main()
