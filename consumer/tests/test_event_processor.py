from datetime import datetime, timezone
from unittest.mock import MagicMock

import pytest

from event_processor import EventProcessor


@pytest.fixture
def processor():
    return EventProcessor(repository=MagicMock(), dlq_publisher=MagicMock())


def test_validate_negative_ship_quantity(processor):
    error = processor._validate(
        {
            "event_type": "PRODUCT_SHIPPED",
            "quantity": -5,
            "product_id": "SKU-1",
            "zone_id": "ZONE-A",
        }
    )
    assert error is not None
    assert "Invalid quantity" in error


def test_validate_unknown_event_type(processor):
    error = processor._validate({"event_type": "UNKNOWN"})
    assert "Unknown event_type" in error


def test_is_stale_when_timestamp_older(processor):
    processor.repository.get_entity_last_timestamp.return_value = datetime(
        2023, 11, 14, 22, 5, 0, tzinfo=timezone.utc
    )
    event = {"event_type": "PRODUCT_RECEIVED", "product_id": "SKU-1", "zone_id": "ZONE-A"}
    event_ts = datetime(2023, 11, 14, 22, 2, 0, tzinfo=timezone.utc)
    assert processor._is_stale(event, event_ts) is True


def test_is_not_stale_when_timestamp_newer(processor):
    processor.repository.get_entity_last_timestamp.return_value = datetime(
        2023, 11, 14, 22, 0, 0, tzinfo=timezone.utc
    )
    event = {"event_type": "PRODUCT_RECEIVED", "product_id": "SKU-1", "zone_id": "ZONE-A"}
    event_ts = datetime(2023, 11, 14, 22, 5, 0, tzinfo=timezone.utc)
    assert processor._is_stale(event, event_ts) is False


def test_duplicate_event_skipped(processor):
    processor.repository.is_event_processed.return_value = True
    result = processor.process({"event_id": "dup", "event_type": "PRODUCT_RECEIVED"}, 0, 0)
    assert result == "duplicate"
