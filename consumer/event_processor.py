from __future__ import annotations

import logging
from datetime import datetime, timezone
from typing import Literal

from cassandra_repository import CassandraRepository
from dlq_publisher import DlqPublisher

logger = logging.getLogger(__name__)

ProcessResult = Literal["processed", "duplicate", "stale"]


class EventProcessor:
    EVENT_TYPES = {
        "PRODUCT_RECEIVED",
        "PRODUCT_SHIPPED",
        "PRODUCT_MOVED",
        "PRODUCT_RESERVED",
        "PRODUCT_RELEASED",
        "INVENTORY_COUNTED",
        "ORDER_CREATED",
        "ORDER_COMPLETED",
    }

    def __init__(self, repository: CassandraRepository, dlq_publisher: DlqPublisher) -> None:
        self.repository = repository
        self.dlq = dlq_publisher

    def process(self, event: dict, partition: int, offset: int) -> ProcessResult:
        event_id = event["event_id"]
        event_type = event["event_type"]

        if self.repository.is_event_processed(event_id):
            logger.info("Skipping duplicate event event_id=%s", event_id)
            return "duplicate"

        validation_error = self._validate(event)
        if validation_error:
            self.dlq.publish(
                original_event=event,
                error_reason=validation_error,
                error_code="VALIDATION_ERROR",
                partition=partition,
                offset=offset,
            )
            batch = self.repository.create_logged_batch()
            self.repository.mark_event_processed(
                batch, event_id, event_type, datetime.now(timezone.utc)
            )
            self.repository.execute_batch(batch)
            return "processed"

        event_ts = self._event_timestamp(event)
        if self._is_stale(event, event_ts):
            logger.info(
                "Skipping stale out-of-order event event_id=%s event_type=%s timestamp=%s",
                event_id,
                event_type,
                event_ts,
            )
            batch = self.repository.create_logged_batch()
            self.repository.mark_event_processed(
                batch, event_id, event_type, datetime.now(timezone.utc)
            )
            self.repository.execute_batch(batch)
            return "stale"

        batch = self.repository.create_logged_batch()
        self._apply_event(batch, event, event_ts)
        self.repository.mark_event_processed(
            batch, event_id, event_type, datetime.now(timezone.utc)
        )
        self.repository.execute_batch(batch)
        return "processed"

    def _event_timestamp(self, event: dict) -> datetime:
        ts_ms = event["timestamp"]
        return datetime.fromtimestamp(ts_ms / 1000, tz=timezone.utc)

    def _entity_keys_for_event(self, event: dict) -> list[str]:
        event_type = event["event_type"]
        if event_type in {"ORDER_CREATED", "ORDER_COMPLETED"}:
            return [f"order:{event['order_id']}"]
        if event_type == "PRODUCT_MOVED":
            product_id = event["product_id"]
            return [
                f"inventory:{product_id}:{event['from_zone_id']}",
                f"inventory:{product_id}:{event['to_zone_id']}",
            ]
        product_id = event.get("product_id")
        zone_id = event.get("zone_id")
        if product_id and zone_id:
            return [f"inventory:{product_id}:{zone_id}"]
        return []

    def _normalize_ts(self, ts: datetime) -> datetime:
        if ts.tzinfo is None:
            return ts.replace(tzinfo=timezone.utc)
        return ts.astimezone(timezone.utc)

    def _is_stale(self, event: dict, event_ts: datetime) -> bool:
        normalized_event_ts = self._normalize_ts(event_ts)
        for entity_key in self._entity_keys_for_event(event):
            last_ts = self.repository.get_entity_last_timestamp(entity_key)
            if last_ts is not None and normalized_event_ts <= self._normalize_ts(last_ts):
                return True
        return False

    def _validate(self, event: dict) -> str | None:
        event_type = event.get("event_type")
        if event_type not in self.EVENT_TYPES:
            return f"Unknown event_type: {event_type}"

        quantity = event.get("quantity")
        if event_type in {"PRODUCT_SHIPPED", "PRODUCT_RESERVED", "PRODUCT_RELEASED", "PRODUCT_MOVED"}:
            if quantity is None:
                return "quantity is required"
            if quantity <= 0:
                return f"Invalid quantity: {quantity} (must be positive)"

        if event_type == "PRODUCT_RECEIVED":
            if quantity is None or quantity <= 0:
                return f"Invalid quantity: {quantity} (must be positive)"
            if not event.get("product_id") or not event.get("zone_id"):
                return "product_id and zone_id are required"

        if event_type == "INVENTORY_COUNTED":
            if event.get("counted_quantity") is None or event.get("counted_quantity") < 0:
                return "counted_quantity must be non-negative"

        if event_type == "PRODUCT_MOVED":
            if not event.get("from_zone_id") or not event.get("to_zone_id"):
                return "from_zone_id and to_zone_id are required"

        if event_type == "ORDER_CREATED":
            if not event.get("order_id") or not event.get("order_items"):
                return "order_id and order_items are required"

        if event_type == "ORDER_COMPLETED":
            if not event.get("order_id"):
                return "order_id is required"

        return None

    def _apply_event(self, batch, event: dict, event_ts: datetime) -> None:
        event_type = event["event_type"]
        event_id = event["event_id"]

        if event_type == "PRODUCT_RECEIVED":
            supplier_id = event.get("supplier_id")
            self.repository.apply_zone_change(
                batch,
                event["product_id"],
                event["zone_id"],
                delta_available=event["quantity"],
                supplier_id=supplier_id,
                last_updated=event_ts,
            )
            self.repository.add_history(
                batch,
                event["product_id"],
                event_ts,
                event_id,
                event_type,
                {"zone_id": event["zone_id"], "quantity": event["quantity"], "supplier_id": supplier_id},
            )
            self.repository.update_entity_version(
                batch, f"inventory:{event['product_id']}:{event['zone_id']}", event_ts
            )
            return

        if event_type == "PRODUCT_SHIPPED":
            self.repository.apply_zone_change(
                batch,
                event["product_id"],
                event["zone_id"],
                delta_available=-event["quantity"],
                last_updated=event_ts,
            )
            self.repository.add_history(
                batch,
                event["product_id"],
                event_ts,
                event_id,
                event_type,
                {"zone_id": event["zone_id"], "quantity": event["quantity"]},
            )
            self.repository.update_entity_version(
                batch, f"inventory:{event['product_id']}:{event['zone_id']}", event_ts
            )
            return

        if event_type == "PRODUCT_MOVED":
            self.repository.apply_zone_change(
                batch,
                event["product_id"],
                event["from_zone_id"],
                delta_available=-event["quantity"],
                last_updated=event_ts,
            )
            self.repository.apply_zone_change(
                batch,
                event["product_id"],
                event["to_zone_id"],
                delta_available=event["quantity"],
                last_updated=event_ts,
            )
            self.repository.add_history(
                batch,
                event["product_id"],
                event_ts,
                event_id,
                event_type,
                {
                    "from_zone_id": event["from_zone_id"],
                    "to_zone_id": event["to_zone_id"],
                    "quantity": event["quantity"],
                },
            )
            self.repository.update_entity_version(
                batch, f"inventory:{event['product_id']}:{event['from_zone_id']}", event_ts
            )
            self.repository.update_entity_version(
                batch, f"inventory:{event['product_id']}:{event['to_zone_id']}", event_ts
            )
            return

        if event_type == "PRODUCT_RESERVED":
            self.repository.apply_zone_change(
                batch,
                event["product_id"],
                event["zone_id"],
                delta_available=-event["quantity"],
                delta_reserved=event["quantity"],
                last_updated=event_ts,
            )
            self.repository.add_history(
                batch,
                event["product_id"],
                event_ts,
                event_id,
                event_type,
                {"zone_id": event["zone_id"], "quantity": event["quantity"]},
            )
            self.repository.update_entity_version(
                batch, f"inventory:{event['product_id']}:{event['zone_id']}", event_ts
            )
            return

        if event_type == "PRODUCT_RELEASED":
            self.repository.apply_zone_change(
                batch,
                event["product_id"],
                event["zone_id"],
                delta_available=event["quantity"],
                delta_reserved=-event["quantity"],
                last_updated=event_ts,
            )
            self.repository.add_history(
                batch,
                event["product_id"],
                event_ts,
                event_id,
                event_type,
                {"zone_id": event["zone_id"], "quantity": event["quantity"]},
            )
            self.repository.update_entity_version(
                batch, f"inventory:{event['product_id']}:{event['zone_id']}", event_ts
            )
            return

        if event_type == "INVENTORY_COUNTED":
            self.repository.apply_zone_change(
                batch,
                event["product_id"],
                event["zone_id"],
                set_available=event["counted_quantity"],
                last_updated=event_ts,
            )
            self.repository.add_history(
                batch,
                event["product_id"],
                event_ts,
                event_id,
                event_type,
                {"zone_id": event["zone_id"], "counted_quantity": event["counted_quantity"]},
            )
            self.repository.update_entity_version(
                batch, f"inventory:{event['product_id']}:{event['zone_id']}", event_ts
            )
            return

        if event_type == "ORDER_CREATED":
            order_id = event["order_id"]
            self.repository.create_order(batch, order_id, event_ts)
            for item in event["order_items"]:
                self.repository.add_order_item(
                    batch, order_id, item["product_id"], item["zone_id"], item["quantity"]
                )
                self.repository.apply_zone_change(
                    batch,
                    item["product_id"],
                    item["zone_id"],
                    delta_available=-item["quantity"],
                    delta_reserved=item["quantity"],
                    last_updated=event_ts,
                )
                self.repository.update_entity_version(
                    batch, f"inventory:{item['product_id']}:{item['zone_id']}", event_ts
                )
            self.repository.update_entity_version(batch, f"order:{order_id}", event_ts)
            return

        if event_type == "ORDER_COMPLETED":
            order_id = event["order_id"]
            items = self.repository.get_order_items(order_id)
            if not items and event.get("order_items"):
                items = [
                    (item["product_id"], item["zone_id"], item["quantity"])
                    for item in event["order_items"]
                ]
            self.repository.complete_order(batch, order_id, event_ts)
            for product_id, zone_id, quantity in items:
                self.repository.apply_zone_change(
                    batch,
                    product_id,
                    zone_id,
                    delta_reserved=-quantity,
                    last_updated=event_ts,
                )
                self.repository.update_entity_version(
                    batch, f"inventory:{product_id}:{zone_id}", event_ts
                )
            self.repository.update_entity_version(batch, f"order:{order_id}", event_ts)
