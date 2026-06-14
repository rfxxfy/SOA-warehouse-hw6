import json
import logging
import os
from datetime import datetime, timezone

from confluent_kafka import Consumer, KafkaException, Producer
from confluent_kafka.schema_registry import SchemaRegistryClient
from confluent_kafka.schema_registry.avro import AvroDeserializer
from confluent_kafka.serialization import MessageField, SerializationContext

from metrics import consumer_lag

logger = logging.getLogger(__name__)
logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")


class WarehouseKafkaConsumer:
    def __init__(
        self,
        bootstrap_servers: str,
        schema_registry_url: str,
        topic: str,
        group_id: str,
        on_invalid_event,
    ) -> None:
        self.topic = topic
        self.group_id = group_id
        self.on_invalid_event = on_invalid_event
        self._connected = False

        schema_registry = SchemaRegistryClient({"url": schema_registry_url})
        self._deserializer = AvroDeserializer(
            schema_registry_client=schema_registry,
            schema_str=None,
        )

        self._consumer = Consumer(
            {
                "bootstrap.servers": bootstrap_servers,
                "group.id": group_id,
                "auto.offset.reset": "earliest",
                "enable.auto.commit": False,
                "session.timeout.ms": 10000,
            }
        )
        self._consumer.subscribe([topic])
        self._connected = True

        self._admin_producer = Producer({"bootstrap.servers": bootstrap_servers})

    def is_connected(self) -> bool:
        return self._connected

    def poll(self, timeout: float = 1.0):
        return self._consumer.poll(timeout)

    def deserialize(self, msg) -> dict:
        value = msg.value()
        if value is None:
            raise ValueError("Empty message value")
        decoded = self._deserializer(
            value, SerializationContext(self.topic, MessageField.VALUE)
        )
        if decoded is None:
            raise ValueError("Failed to deserialize Avro payload")
        return decoded

    def commit_message(self, msg) -> None:
        self._consumer.commit(message=msg, asynchronous=False)

    def log_processed(self, event: dict, msg) -> None:
        logger.info(
            "Processed event event_id=%s event_type=%s partition=%s offset=%s",
            event.get("event_id"),
            event.get("event_type"),
            msg.partition(),
            msg.offset(),
        )

    def refresh_lag_metrics(self) -> None:
        try:
            committed = self._consumer.committed(
                [__import__("confluent_kafka").TopicPartition(self.topic, p) for p in range(3)],
                timeout=5,
            )
            for tp in committed:
                if tp.offset < 0:
                    continue
                low, high = self._consumer.get_watermark_offsets(tp, timeout=5)
                lag = max(high - tp.offset, 0)
                consumer_lag.labels(topic=self.topic, partition=str(tp.partition)).set(lag)
        except KafkaException:
            logger.exception("Failed to refresh consumer lag metrics")
