import pytest

from producer import make_event


def test_make_event_defaults():
    event = make_event("PRODUCT_RECEIVED", product_id="SKU-1", zone_id="ZONE-A", quantity=10)
    assert event["event_type"] == "PRODUCT_RECEIVED"
    assert event["product_id"] == "SKU-1"
    assert event["quantity"] == 10
    assert event["supplier_id"] is None
    assert event["event_id"]


def test_make_event_custom_timestamp():
    event = make_event(
        "PRODUCT_SHIPPED",
        event_id="evt-1",
        timestamp_ms=1700000000000,
        product_id="SKU-1",
        zone_id="ZONE-A",
        quantity=5,
    )
    assert event["event_id"] == "evt-1"
    assert event["timestamp"] == 1700000000000


def test_make_event_order_items():
    items = [{"product_id": "SKU-1", "zone_id": "ZONE-A", "quantity": 3}]
    event = make_event("ORDER_CREATED", order_id="ORD-1", order_items=items)
    assert event["order_items"] == items
