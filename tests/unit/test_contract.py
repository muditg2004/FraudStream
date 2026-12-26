import json
import logging
from datetime import UTC, datetime

import pytest
from pydantic import ValidationError

from fraudstream.common.config import Settings
from fraudstream.common.events import TransactionEvent
from fraudstream.common.logging import JsonFormatter

pytestmark = pytest.mark.unit


def test_roundtrip(event):
    model = TransactionEvent.model_validate(event)
    wire = model.model_dump_json()
    assert wire == json.dumps(event, separators=(",", ":"))
    assert TransactionEvent.model_validate_json(wire) == model
    assert (
        TransactionEvent(**{**event, "amount_minor": 2**63 - 1}).amount_minor
        == 2**63 - 1
    )


def test_offset(event):
    event["event_time"] = "2026-12-25T23:30:00+05:30"
    value = TransactionEvent(**event).event_time
    assert value.tzinfo is UTC and value.hour == 18 and value.minute == 0


@pytest.mark.parametrize(
    "field,value",
    [
        *(("amount_minor", x) for x in [-1, 0, True, False, 1.0, "1", 2**63]),
        ("transaction_id", "bad"),
        *(("schema_version", x) for x in [0, 2, True, False, "1", 1.0]),
        ("currency", "USD"),
        ("unknown", 1),
        ("is_fraud", False),
        ("fraud_label", 1),
        ("event_time", "2026-12-25T18:00:00"),
        ("event_time", 1234),
        ("account_id", " "),
        ("device_id", ""),
        ("merchant_id", "a" * 65),
        ("country", "in"),
        ("country", "IND"),
        ("merchant_category", "invalid"),
        ("channel", "invalid"),
    ],
)
def test_rejected(event, field, value):
    event[field] = value
    with pytest.raises(ValidationError) as exc:
        TransactionEvent(**event)
    assert exc.value.errors()[0]["loc"] == (field,)
    with pytest.raises(ValidationError):
        TransactionEvent.model_validate_json(json.dumps(event))


def test_required(event):
    for key in event:
        with pytest.raises(ValidationError):
            TransactionEvent(**{k: v for k, v in event.items() if k != key})


def test_config():
    args = dict(
        _env_file=None,
        postgres_user="local",
        postgres_db="test",
        postgres_password="special@pass",
    )
    settings = Settings(**args)
    assert settings.database_url.password == "special@pass"
    assert "special@pass" not in repr(settings)
    for invalid in [
        dict(postgres_port=65536),
        dict(log_level="LOUD"),
        dict(postgres_password=""),
        dict(transaction_topic="same", dead_letter_topic="same"),
    ]:
        with pytest.raises(ValidationError):
            Settings(**(args | invalid))


def test_logging():
    record = logging.getLogger("test").makeRecord(
        "test",
        logging.INFO,
        "",
        1,
        "ready",
        (),
        None,
        extra={"partition": 1, "password": "private", "payload": "private"},
    )
    fields = json.loads(JsonFormatter("api").format(record))
    assert (
        datetime.fromisoformat(fields.pop("timestamp")).utcoffset().total_seconds() == 0
    )
    assert fields == dict(
        level="INFO", logger="test", service="api", message="ready", partition=1
    )
