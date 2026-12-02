import sys
import os
import uuid
from datetime import datetime, timezone
import pytest
from pydantic import ValidationError

sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), "../src")))
from streaming.consumer import OrderEvent


def test_valid_order_event():
    """Проверка, что корректное событие успешно проходит валидацию."""
    payload = {
        "event_id": str(uuid.uuid4()),
        "order_id": "e481f51cbdc54678b7cc49136f2d6af7",
        "new_status": "shipped",
        "event_timestamp": datetime.now(timezone.utc).isoformat(),
    }
    event = OrderEvent(**payload)
    assert event.new_status == "shipped"
    assert event.order_id == payload["order_id"]


def test_invalid_status_rejected():
    """Проверка, что неизвестный статус заказа отклоняется (Data Quality)."""
    payload = {
        "event_id": str(uuid.uuid4()),
        "order_id": "e481f51cbdc54678b7cc49136f2d6af7",
        "new_status": "INVALID_STATUS",
        "event_timestamp": datetime.now(timezone.utc).isoformat(),
    }
    with pytest.raises(ValidationError):
        OrderEvent(**payload)


def test_missing_required_fields_rejected():
    """Проверка, что событие без event_id или order_id отклоняется."""
    payload = {
        "event_id": "short",  # Слишком короткий ID (< 10 символов)
        "order_id": "e481f51cbdc54678b7cc49136f2d6af7",
        "new_status": "delivered",
        "event_timestamp": datetime.now(timezone.utc).isoformat(),
    }
    with pytest.raises(ValidationError):
        OrderEvent(**payload)
