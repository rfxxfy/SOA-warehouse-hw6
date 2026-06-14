import json
import logging
from datetime import datetime, timezone

from confluent_kafka import Producer

logger = logging.getLogger(__name__)


class DlqPublisher:
    def __init__(self, bootstrap_servers: str, topic: str) -> None:
        self.topic = topic
        self.producer = Producer({"bootstrap.servers": bootstrap_servers})

    def publish(
        self,
        original_event: dict,
        error_reason: str,
        error_code: str,
        partition: int,
        offset: int,
    ) -> None:
        payload = {
            "original_event": original_event,
            "error_reason": error_reason,
            "error_code": error_code,
            "failed_at": datetime.now(timezone.utc).isoformat().replace("+00:00", "Z"),
            "kafka_metadata": {
                "partition": partition,
                "offset": offset,
            },
        }
        encoded = json.dumps(payload).encode("utf-8")
        self.producer.produce(self.topic, value=encoded)
        self.producer.flush()
        logger.warning(
            "Sent event to DLQ event_id=%s error_code=%s reason=%s",
            original_event.get("event_id"),
            error_code,
            error_reason,
        )
