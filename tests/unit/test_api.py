import json
from base64 import b64decode, urlsafe_b64encode
from datetime import UTC, datetime
from types import SimpleNamespace
from unittest.mock import MagicMock
from uuid import uuid4

import pytest
from fastapi import HTTPException
from fastapi.testclient import TestClient
from pydantic import ValidationError
from sqlalchemy.exc import ProgrammingError, TimeoutError

from fraudstream.api import main, pagination, schemas

pytestmark = pytest.mark.unit


@pytest.fixture
def web(monkeypatch):
    monkeypatch.setattr(main, "Settings", lambda: SimpleNamespace(log_level="INFO"))
    engine = MagicMock()
    with TestClient(main.create_app(engine)) as client:
        yield client
    engine.dispose.assert_not_called()


@pytest.mark.parametrize(
    "path",
    [
        "transactions?limit=0",
        "transactions?limit=1.0",
        "transactions?limit=0&limit=1",
        "alerts?risk_level=LOW&risk_level=HIGH",
        "stats?limit=5",
        "alerts?account_id=" + "x" * 65,
        "transactions?channel=online&channel=online",
        "transactions/09d81c2f-df1a-5a75-8387-a828d4046809?unknown=x",
        "alerts?limit=101",
        "transactions?event_from=123456",
        "transactions?event_to=2026-01-01T00:00:00",
        "transactions?event_from=2026-01-01T00:00:00Z&event_to=2026-01-01T00:00:00Z",
        "alerts?created_from=2026-01-02T00:00:00Z&created_to=2026-01-01T00:00:00Z",
        "alerts?risk_level=LOW",
        "transactions?risk_level=urgent",
        "transactions?channel=cash",
        "transactions?merchant_category=bogus",
        "transactions?late_event=maybe",
        "alerts?account_id=a%20b",
        "transactions?account_id=a%00b",
        "alerts?unknown=x",
        "alerts?cursor=",
        "transactions?cursor=" + "x" * 513,
        "transactions/not-a-uuid",
        "alerts/not-a-uuid",
    ],
)
def test_invalid(web, path):
    r = web.get("/api/v1/" + path)
    assert r.status_code == 422 and set(r.json()) == {"detail"}


def test_cursor():
    now = datetime.now(UTC)
    key = uuid4()
    params = schemas.Transactions(
        limit=1, account_id="X", event_from="2026-01-01T01:00:00+01:00"
    )
    token = pagination.encode(params, now, key)
    args = dict(
        account_id="X", cursor=token, limit=100, event_from="2026-01-01T00:00:00Z"
    )
    assert pagination.decode(schemas.Transactions(**args)) == (now, key)
    for bad in [
        schemas.Alerts(cursor=token),
        schemas.Transactions(cursor=token),
        *(
            schemas.Transactions(**(args | {"cursor": c}))
            for c in ["-", token + "=", "W10", "💥", token[:-2]]
        ),
    ]:
        with pytest.raises(HTTPException) as exc:
            pagination.decode(bad)
        assert exc.value.status_code == 422


def test_contract(web):
    assert web.get("/docs").status_code == 200
    paths = web.get("/openapi.json").json()["paths"]
    assert len(paths) == 7 and all(set(method) == {"get"} for method in paths.values())
    assert schemas.Transactions().limit == 50
    with pytest.raises(ValidationError):
        schemas.Scores(ml_probability=1.5, rule_score=0, final_risk_score=1)
    with pytest.raises(ValidationError):
        schemas.Distribution(LOW=0, HIGH=0)


@pytest.mark.parametrize(
    "error,status",
    [
        (TimeoutError("private"), 503),
        (ProgrammingError("private", {}, ValueError()), 500),
        (RuntimeError("private"), 500),
    ],
)
def test_safe_failure(web, monkeypatch, error, status):
    sessions = MagicMock()
    web.app.state.sessions = sessions

    def fail(db):
        raise error

    monkeypatch.setattr(main.queries, "statistics", fail)
    r = web.get("/api/v1/stats")
    assert r.status_code == status and "private" not in r.text
    sessions.return_value.__exit__.assert_called_once()


def test_owned_engine(monkeypatch):
    engine = MagicMock()
    make = MagicMock(return_value=engine)
    monkeypatch.setattr(main, "make_engine", make)
    monkeypatch.setattr(main, "Settings", lambda: SimpleNamespace(log_level="INFO"))
    with TestClient(main.create_app()) as client:
        for _ in range(2):
            assert client.get("/health/live").status_code == 200
        make.assert_called_once()
        engine.connect.assert_not_called()
    engine.dispose.assert_called_once()


def test_empty_stats():
    db = MagicMock()
    db.execute.return_value.mappings.return_value.one.return_value = dict(
        total_transactions=0,
        total_accounts=0,
        total_assessments=0,
        total_alerts=0,
        late_transactions=0,
        LOW=0,
        MEDIUM=0,
        HIGH=0,
        latest_processed_at=None,
        generated_at=datetime.now(UTC),
    )
    result = schemas.Statistics(**main.queries.statistics(db))
    assert result.alert_rate == 0 and result.latest_processed_at is None
    db.execute.assert_called_once()


def test_bad_cursor_fields():
    valid = pagination.encode(schemas.Alerts(), datetime.now(UTC), uuid4())
    fields = json.loads(b64decode(valid + "==", altchars=b"-_"))
    for i, value in [
        (0, True),
        (0, 1.0),
        (0, 2),
        (1, "Transactions"),
        (2, {}),
        (3, "2026-01-01T00:00:00"),
        (3, "bad"),
        (4, "bad"),
        (4, True),
    ]:
        bad = fields.copy()
        bad[i] = value
        cursor = (
            urlsafe_b64encode(json.dumps(bad, separators=(",", ":")).encode())
            .decode()
            .rstrip("=")
        )
        with pytest.raises(HTTPException) as exc:
            pagination.decode(schemas.Alerts(cursor=cursor))
        assert exc.value.status_code == 422


def test_response_failure(web, monkeypatch, capsys):
    monkeypatch.setattr(
        main.queries, "statistics", lambda db: {"total_alerts": "private-marker"}
    )
    r = web.get("/api/v1/stats")
    assert r.status_code == 500 and r.json() == {"detail": "internal error"}
    assert "private-marker" not in capsys.readouterr().err


def test_readiness_programming_failure(web):
    db = MagicMock()
    web.app.state.sessions = MagicMock()
    web.app.state.sessions.return_value.__enter__.return_value = db
    db.scalars.side_effect = ProgrammingError("private", {}, ValueError())
    r = web.get("/health/ready")
    assert r.status_code == 500 and r.json() == {"detail": "internal error"}
