import logging
import os
import threading
import time
from datetime import datetime, timezone

from flask import Flask, Response, jsonify
from prometheus_client import CONTENT_TYPE_LATEST, generate_latest

from cassandra_repository import CassandraRepository
from dlq_publisher import DlqPublisher
from event_processor import EventProcessor
from http_metrics import register_http_metrics
from kafka_consumer import WarehouseKafkaConsumer
from metrics import (
    cassandra_write_errors_total,
    consumer_lag,
    event_processing_duration_seconds,
    events_processed_total,
    set_health_status,
)

app = Flask(__name__)
register_http_metrics(app)

repository: CassandraRepository | None = None
kafka_consumer: WarehouseKafkaConsumer | None = None
processor: EventProcessor | None = None
dlq_publisher: DlqPublisher | None = None
consumer_thread: threading.Thread | None = None
stop_event = threading.Event()
logger = logging.getLogger(__name__)
logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")


def utc_now() -> datetime:
    return datetime.now(timezone.utc)


def process_message(msg, raw_event: dict) -> None:
    assert processor is not None
    assert kafka_consumer is not None

    start = time.perf_counter()
    event_type = raw_event.get("event_type", "UNKNOWN")

    try:
        result = processor.process(raw_event, msg.partition(), msg.offset())
        if result == "processed":
            events_processed_total.labels(event_type=event_type).inc()
        kafka_consumer.commit_message(msg)
        kafka_consumer.log_processed(raw_event, msg)
    except Exception as exc:
        cassandra_write_errors_total.inc()
        if dlq_publisher is not None:
            dlq_publisher.publish(
                original_event=raw_event,
                error_reason=str(exc),
                error_code="PROCESSING_ERROR",
                partition=msg.partition(),
                offset=msg.offset(),
            )
        kafka_consumer.commit_message(msg)
    finally:
        event_processing_duration_seconds.observe(time.perf_counter() - start)


def consumer_loop() -> None:
    global kafka_consumer
    assert kafka_consumer is not None

    while not stop_event.is_set():
        try:
            msg = kafka_consumer.poll(timeout=1.0)
            if msg is None:
                kafka_consumer.refresh_lag_metrics()
                continue
            if msg.error():
                continue

            raw_event = kafka_consumer.deserialize(msg)
            process_message(msg, raw_event)
            kafka_consumer.refresh_lag_metrics()
        except ValueError as exc:
            logger.exception("Invalid message")
            if dlq_publisher is not None:
                dlq_publisher.publish(
                    original_event={"raw": str(msg.value())},
                    error_reason=str(exc),
                    error_code="DESERIALIZATION_ERROR",
                    partition=msg.partition() if msg else -1,
                    offset=msg.offset() if msg else -1,
                )
            if msg is not None:
                kafka_consumer.commit_message(msg)
        except Exception:
            set_health_status(False)
            time.sleep(1)


@app.route("/health")
def health():
    healthy = (
        repository is not None
        and repository.is_healthy()
        and kafka_consumer is not None
        and kafka_consumer.is_connected()
    )
    set_health_status(healthy)
    status_code = 200 if healthy else 503
    return jsonify({"status": "ok" if healthy else "unavailable"}), status_code


@app.route("/metrics")
def metrics():
    return Response(generate_latest(), mimetype=CONTENT_TYPE_LATEST)


def main() -> None:
    global repository, kafka_consumer, processor, dlq_publisher, consumer_thread

    hosts = os.environ.get("CASSANDRA_HOSTS", "cassandra-1").split(",")
    repository = CassandraRepository(
        hosts=hosts,
        keyspace=os.environ.get("CASSANDRA_KEYSPACE", "warehouse"),
        write_cl=os.environ.get("CASSANDRA_WRITE_CL", "QUORUM"),
        read_cl=os.environ.get("CASSANDRA_READ_CL", "ONE"),
    )

    dlq_publisher = DlqPublisher(
        bootstrap_servers=os.environ["KAFKA_BOOTSTRAP"],
        topic=os.environ.get("KAFKA_DLQ_TOPIC", "warehouse-events-dlq"),
    )

    processor = EventProcessor(repository=repository, dlq_publisher=dlq_publisher)

    kafka_consumer = WarehouseKafkaConsumer(
        bootstrap_servers=os.environ["KAFKA_BOOTSTRAP"],
        schema_registry_url=os.environ["SCHEMA_REGISTRY_URL"],
        topic=os.environ.get("KAFKA_TOPIC", "warehouse-events"),
        group_id=os.environ.get("KAFKA_GROUP_ID", "warehouse-state-consumer"),
        on_invalid_event=lambda event, reason, partition, offset: dlq_publisher.publish(
            original_event=event,
            error_reason=reason,
            error_code="VALIDATION_ERROR",
            partition=partition,
            offset=offset,
        ),
    )

    consumer_thread = threading.Thread(target=consumer_loop, daemon=True)
    consumer_thread.start()

    port = int(os.environ.get("METRICS_PORT", "8080"))
    app.run(host="0.0.0.0", port=port, threaded=True)


if __name__ == "__main__":
    main()
