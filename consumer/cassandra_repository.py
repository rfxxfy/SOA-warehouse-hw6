from __future__ import annotations

import json
import logging
from datetime import datetime, timezone
from typing import Any

from cassandra import ConsistencyLevel
from cassandra.cluster import Cluster
from cassandra.policies import DCAwareRoundRobinPolicy
from cassandra.query import BatchStatement, BatchType, PreparedStatement, SimpleStatement

logger = logging.getLogger(__name__)


class CassandraRepository:
    def __init__(self, hosts: list[str], keyspace: str, write_cl: str, read_cl: str) -> None:
        self.keyspace = keyspace
        self.write_cl = getattr(ConsistencyLevel, write_cl)
        self.read_cl = getattr(ConsistencyLevel, read_cl)

        self.cluster = Cluster(
            hosts,
            load_balancing_policy=DCAwareRoundRobinPolicy(local_dc="datacenter1"),
        )
        self.session = self.cluster.connect(keyspace)

        self._prepare_statements()

    def _prepare_statements(self) -> None:
        self.stmts = {
            "get_zone_row": self.session.prepare(
                "SELECT available_quantity, reserved_quantity, supplier_id "
                "FROM inventory_by_product_zone WHERE product_id = ? AND zone_id = ?"
            ),
            "insert_processed": self.session.prepare(
                "INSERT INTO processed_events (event_id, event_type, processed_at) VALUES (?, ?, ?)"
            ),
            "is_processed": self.session.prepare(
                "SELECT event_id FROM processed_events WHERE event_id = ?"
            ),
            "get_entity_version": self.session.prepare(
                "SELECT last_event_timestamp FROM entity_versions WHERE entity_key = ?"
            ),
            "upsert_entity_version": self.session.prepare(
                "INSERT INTO entity_versions (entity_key, last_event_timestamp) VALUES (?, ?)"
            ),
            "upsert_order": self.session.prepare(
                "INSERT INTO orders (order_id, status, created_at, completed_at) VALUES (?, ?, ?, ?)"
            ),
            "insert_order_item": self.session.prepare(
                "INSERT INTO order_items (order_id, product_id, zone_id, quantity) VALUES (?, ?, ?, ?)"
            ),
            "get_order_items": self.session.prepare(
                "SELECT product_id, zone_id, quantity FROM order_items WHERE order_id = ?"
            ),
            "update_order_status": self.session.prepare(
                "UPDATE orders SET status = ?, completed_at = ? WHERE order_id = ?"
            ),
            "insert_history": self.session.prepare(
                "INSERT INTO event_history (product_id, event_timestamp, event_id, event_type, details) "
                "VALUES (?, ?, ?, ?, ?)"
            ),
            "update_zone": self.session.prepare(
                "UPDATE inventory_by_product_zone SET available_quantity = ?, reserved_quantity = ?, "
                "supplier_id = ?, last_updated = ? WHERE product_id = ? AND zone_id = ?"
            ),
            "update_product": self.session.prepare(
                "UPDATE inventory_by_product SET available_quantity = ?, reserved_quantity = ? "
                "WHERE product_id = ? AND zone_id = ?"
            ),
            "update_by_zone": self.session.prepare(
                "UPDATE inventory_by_zone SET available_quantity = ?, reserved_quantity = ? "
                "WHERE zone_id = ? AND product_id = ?"
            ),
        }

    def _execute_read(self, stmt: PreparedStatement, params: tuple):
        bound = stmt.bind(params)
        bound.consistency_level = self.read_cl
        return self.session.execute(bound)

    def is_healthy(self) -> bool:
        try:
            self.session.execute("SELECT now() FROM system.local")
            return True
        except Exception:
            return False

    def is_event_processed(self, event_id: str) -> bool:
        row = self._execute_read(self.stmts["is_processed"], (event_id,)).one()
        return row is not None

    def get_entity_last_timestamp(self, entity_key: str) -> datetime | None:
        row = self._execute_read(self.stmts["get_entity_version"], (entity_key,)).one()
        if row is None:
            return None
        return row.last_event_timestamp

    def mark_event_processed(self, batch: BatchStatement, event_id: str, event_type: str, processed_at: datetime) -> None:
        batch.add(self.stmts["insert_processed"], (event_id, event_type, processed_at))

    def update_entity_version(self, batch: BatchStatement, entity_key: str, event_ts: datetime) -> None:
        batch.add(self.stmts["upsert_entity_version"], (entity_key, event_ts))

    def get_zone_inventory(self, product_id: str, zone_id: str) -> dict[str, Any]:
        row = self._execute_read(self.stmts["get_zone_row"], (product_id, zone_id)).one()
        if row is None:
            return {"available_quantity": 0, "reserved_quantity": 0, "supplier_id": None}
        return {
            "available_quantity": row.available_quantity or 0,
            "reserved_quantity": row.reserved_quantity or 0,
            "supplier_id": row.supplier_id,
        }

    def apply_zone_change(
        self,
        batch: BatchStatement,
        product_id: str,
        zone_id: str,
        delta_available: int = 0,
        delta_reserved: int = 0,
        set_available: int | None = None,
        supplier_id: str | None = None,
        last_updated: datetime | None = None,
    ) -> tuple[int, int]:
        current = self.get_zone_inventory(product_id, zone_id)
        available = current["available_quantity"]
        reserved = current["reserved_quantity"]

        if set_available is not None:
            available = set_available
        else:
            available += delta_available
        reserved += delta_reserved

        if available < 0 or reserved < 0:
            raise ValueError(
                f"Negative inventory for product={product_id} zone={zone_id}: "
                f"available={available}, reserved={reserved}"
            )

        updated_at = last_updated or datetime.now(timezone.utc)
        existing_supplier = current["supplier_id"]
        final_supplier = supplier_id if supplier_id is not None else existing_supplier

        batch.add(
            self.stmts["update_zone"],
            (available, reserved, final_supplier, updated_at, product_id, zone_id),
        )
        batch.add(
            self.stmts["update_product"],
            (available, reserved, product_id, zone_id),
        )
        batch.add(
            self.stmts["update_by_zone"],
            (available, reserved, zone_id, product_id),
        )

        return available, reserved

    def execute_batch(self, batch: BatchStatement) -> None:
        batch.consistency_level = self.write_cl
        self.session.execute(batch)

    def create_logged_batch(self) -> BatchStatement:
        return BatchStatement(batch_type=BatchType.LOGGED)

    def add_history(
        self,
        batch: BatchStatement,
        product_id: str,
        event_ts: datetime,
        event_id: str,
        event_type: str,
        details: dict[str, Any],
    ) -> None:
        batch.add(
            self.stmts["insert_history"],
            (product_id, event_ts, event_id, event_type, json.dumps(details)),
        )

    def create_order(self, batch: BatchStatement, order_id: str, created_at: datetime) -> None:
        batch.add(self.stmts["upsert_order"], (order_id, "CREATED", created_at, None))

    def add_order_item(
        self, batch: BatchStatement, order_id: str, product_id: str, zone_id: str, quantity: int
    ) -> None:
        batch.add(self.stmts["insert_order_item"], (order_id, product_id, zone_id, quantity))

    def complete_order(self, batch: BatchStatement, order_id: str, completed_at: datetime) -> None:
        batch.add(self.stmts["update_order_status"], ("COMPLETED", completed_at, order_id))

    def get_order_items(self, order_id: str) -> list[tuple[str, str, int]]:
        rows = self._execute_read(self.stmts["get_order_items"], (order_id,))
        return [(row.product_id, row.zone_id, row.quantity) for row in rows]

    def query_zone_inventory(self, product_id: str, zone_id: str) -> dict[str, Any] | None:
        row = self._execute_read(self.stmts["get_zone_row"], (product_id, zone_id)).one()
        if row is None:
            return None
        return {
            "available_quantity": row.available_quantity,
            "reserved_quantity": row.reserved_quantity,
            "supplier_id": row.supplier_id,
        }

    def query_product_inventory(self, product_id: str) -> list[dict[str, Any]]:
        stmt = SimpleStatement(
            "SELECT zone_id, available_quantity, reserved_quantity "
            "FROM inventory_by_product WHERE product_id = %s"
        )
        stmt.consistency_level = self.read_cl
        rows = self.session.execute(stmt, (product_id,))
        return [
            {
                "zone_id": row.zone_id,
                "available_quantity": row.available_quantity,
                "reserved_quantity": row.reserved_quantity,
            }
            for row in rows
        ]

    def query_zone_products(self, zone_id: str) -> list[dict[str, Any]]:
        stmt = SimpleStatement(
            "SELECT product_id, available_quantity, reserved_quantity "
            "FROM inventory_by_zone WHERE zone_id = %s"
        )
        stmt.consistency_level = self.read_cl
        rows = self.session.execute(stmt, (zone_id,))
        return [
            {
                "product_id": row.product_id,
                "available_quantity": row.available_quantity,
                "reserved_quantity": row.reserved_quantity,
            }
            for row in rows
        ]
