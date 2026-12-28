from datetime import UTC, datetime, timedelta
from types import SimpleNamespace
from uuid import uuid4

import pytest
from fastapi.testclient import TestClient
from sqlalchemy import event as sql_event
from sqlalchemy import select, text, update

from fraudstream.api.main import create_app
from fraudstream.common.config import Rules, Settings
from fraudstream.common.events import TransactionEvent
from fraudstream.consumer.service import Processor
from fraudstream.database.models import FraudAlert, RiskAssessment, Transaction
from fraudstream.database.session import make_engine, session_factory

pytestmark = pytest.mark.integration
tx = "/api/v1/transactions"
alerts = "/api/v1/alerts"
stats = "/api/v1/stats"


@pytest.fixture
def web(database, monkeypatch, tmp_path):
    assert database.url.database.startswith("fs_test_")
    with database.begin() as db:
        db.execute(
            text("TRUNCATE fraud_alerts, risk_assessments, transactions, account_state")
        )
    monkeypatch.setenv("KAFKA_BOOTSTRAP_SERVERS", "127.0.0.1:1")
    monkeypatch.setenv("MODEL_DIR", str(tmp_path / "missing"))
    with TestClient(create_app(database)) as client:
        yield client
    assert database.pool.checkedout() == 0


def test_empty(web, database):
    for path in [tx, alerts]:
        assert web.get(path).json() == dict(
            items=[], limit=50, has_more=False, next_cursor=None
        )
        assert web.get(path + "/" + str(uuid4())).status_code == 404
        assert web.get(path + "/bad").status_code == 422
    result = web.get(stats).json()
    assert result.pop("generated_at").endswith("Z")
    assert result == dict(
        total_transactions=0,
        total_alerts=0,
        total_assessments=0,
        total_accounts=0,
        late_transactions=0,
        latest_processed_at=None,
        risk_distribution=dict(LOW=0, MEDIUM=0, HIGH=0),
        alert_rate=0.0,
    )


def test_decisions(web, database, event):
    predictor = SimpleNamespace(
        model_version="fixture",
        artifact_sha256="f" * 64,
        threshold=0.6,
        predict=lambda e: 0.9 if e.amount_minor % 2 else 0.1,
    )
    proc = Processor(session_factory(database), predictor, Rules())
    start = datetime(2026, 1, 1, tzinfo=UTC)
    events = []
    for i in range(14):
        item = TransactionEvent(
            **(
                event
                | dict(
                    transaction_id=uuid4(),
                    account_id="B" if i == 12 else "A",
                    event_time=start + timedelta(seconds=i if i < 13 else -1),
                    amount_minor=100 + i if i != 10 else 10000,
                    channel="pos" if i == 1 else "online",
                    merchant_category="other" if i == 1 else "travel",
                )
            )
        )
        proc.process(item)
        events.append(item)
    with proc.sessions.begin() as db:
        db.execute(update(Transaction).values(processed_at=start))
        db.execute(update(FraudAlert).values(created_at=start))
        db.execute(
            update(FraudAlert)
            .where(FraudAlert.transaction_id == events[1].transaction_id)
            .values(created_at=start + timedelta(seconds=1))
        )
        stored = {str(r.transaction_id): r for r in db.scalars(select(RiskAssessment))}
        signals = list(
            db.scalars(
                select(FraudAlert).order_by(
                    FraudAlert.created_at.desc(), FraudAlert.alert_id.desc()
                )
            )
        )

    def page(path, **params):
        r = web.get(path, params=params)
        assert r.status_code == 200, r.text
        return r.json()

    data = page(stats)
    assert data["total_transactions"] == data["total_assessments"] == 14
    assert data["total_accounts"] == 2 and data["late_transactions"] == 1
    assert (
        data["total_alerts"] == len(signals) and data["alert_rate"] == len(signals) / 14
    )
    assert data["latest_processed_at"] == "2026-01-01T00:00:00Z"
    for level in ("LOW", "MEDIUM", "HIGH"):
        n = sum(r.risk_level == level for r in stored.values())
        assert (
            n
            == data["risk_distribution"][level]
            == len(page(tx, risk_level=level)["items"])
            > 0
        )
        if level != "LOW":
            assert len(page(alerts, risk_level=level)["items"]) == n
    for path, key, expected in [
        (tx, "transaction_id", sorted(stored, reverse=True)),
        (alerts, "alert_id", [str(a.alert_id) for a in signals]),
    ]:
        cursor = {}
        seen = []
        for _ in range(10):
            result = page(path, limit=3, **cursor)
            assert len(result["items"]) <= 3
            seen.extend(row[key] for row in result["items"])
            if not result["has_more"]:
                assert result["next_cursor"] is None
                break
            cursor = {"cursor": result["next_cursor"]}
            assert web.get(path, params=cursor | {"account_id": "A"}).status_code == 422
            assert (
                web.get(tx if path == alerts else alerts, params=cursor).status_code
                == 422
            )
        else:
            pytest.fail("no final page")
        assert seen == expected
    bounds = dict(
        event_from=start.isoformat(),
        event_to=(start + timedelta(seconds=2)).isoformat(),
    )
    assert len(page(tx, **bounds)["items"]) == 2
    assert len(page(tx, late_event=True)["items"]) == 1
    assert len(page(tx, account_id="B")["items"]) == 1
    for filt in [
        dict(channel="pos"),
        dict(merchant_category="other"),
        dict(
            channel="pos",
            merchant_category="other",
            late_event=False,
            risk_level="MEDIUM",
            account_id="A",
            **bounds,
        ),
    ]:
        (only,) = page(tx, **filt)["items"]
        assert only["transaction_id"] == str(events[1].transaction_id)
    assert page(alerts, account_id="B")["items"] == []
    assert (
        len(
            page(
                alerts,
                created_from=start.isoformat(),
                created_to=(start + timedelta(seconds=1)).isoformat(),
            )["items"]
        )
        == len(signals) - 1
    )
    (only,) = page(
        alerts,
        created_from=(start + timedelta(seconds=1)).isoformat(),
        account_id="A",
        risk_level="MEDIUM",
    )["items"]
    assert only["reasons"] == signals[0].reasons
    assert page(alerts + "/" + only["alert_id"]) == page(
        tx + "/" + only["transaction_id"]
    )
    for item in events:
        key = str(item.transaction_id)
        detail = page(tx + "/" + key)
        row = stored[key]
        assert detail["feature_snapshot"] == row.feature_snapshot
        assert detail["rule_reasons"] == row.rule_reasons
        assert (
            detail["amount_minor"] == item.amount_minor
            and type(detail["amount_minor"]) is int
        )
        assert bool(detail["alert"]) == (row.risk_level != "LOW")
        if detail["alert"]:
            assert detail["alert"]["reasons"] == row.rule_reasons
    statements = []

    def capture(conn, cursor, statement, *args):
        statements.append(statement)

    sql_event.listen(database, "before_cursor_execute", capture)
    try:
        for path in (tx, alerts, stats):
            statements.clear()
            page(path)
            assert len(statements) == 1
            if path != stats:
                assert (
                    "LIMIT" in statements[0] and "count(" not in statements[0].lower()
                )
    finally:
        sql_event.remove(database, "before_cursor_execute", capture)


def test_uncommitted_and_missing(web, database, event):
    item = TransactionEvent(**event)
    path = tx + "/" + str(item.transaction_id)
    with session_factory(database).begin() as db:
        db.add(Transaction(**item.model_dump()))
        db.flush()
        assert web.get(path).status_code == 404
    response = web.get(path)
    assert response.status_code == 500 and response.json() == {
        "detail": "internal error"
    }
    assert str(item.transaction_id) not in {
        row["transaction_id"] for row in web.get(tx).json()["items"]
    }


def test_schema(web, database):
    with database.begin() as db:
        db.execute(text("UPDATE alembic_version SET version_num='old'"))
    try:
        assert web.get("/health/ready").status_code == 503
        assert web.get("/health/live").status_code == 200
    finally:
        with database.begin() as db:
            db.execute(text("UPDATE alembic_version SET version_num='6e50888bd605'"))
    assert web.get("/health/ready").status_code == 200


def test_unavailable():
    bad = make_engine(
        Settings().model_copy(update={"postgres_port": 1, "postgres_host": "127.0.0.1"})
    )
    try:
        with TestClient(create_app(bad)) as client:
            for path in [tx, alerts, stats, "/health/ready"]:
                r = client.get(path)
                assert r.status_code == 503 and r.json() == {
                    "detail": "database unavailable"
                }
            assert client.get("/health/live").status_code == 200
    finally:
        bad.dispose()


def test_owned_connections(database, monkeypatch):
    monkeypatch.setenv("POSTGRES_DB", database.url.database)
    app = create_app()
    with TestClient(app) as client:
        engine = app.state.db
        with engine.connect() as conn:
            assert (
                conn.exec_driver_sql("SHOW transaction_read_only").scalar_one() == "on"
            )
            assert conn.exec_driver_sql("SHOW statement_timeout").scalar_one() == "5s"
        assert engine.pool.timeout() == 3
        for _ in range(12):
            assert client.get(tx + "/" + str(uuid4())).status_code == 404
            assert engine.pool.checkedout() == 0
        assert client.get(stats).status_code == 200
        assert engine.pool.checkedout() == 0


@pytest.mark.parametrize("table", ["alembic_version", "risk_assessments"])
def test_missing_schema(web, database, table):
    assert database.url.database.startswith("fs_test_")
    with database.begin() as db:
        db.exec_driver_sql(f"ALTER TABLE {table} RENAME TO unavailable_table")
    try:
        for _ in range(3):
            assert web.get("/health/ready").status_code == 503
            assert database.pool.checkedout() == 0
        assert web.get("/health/live").status_code == 200
        if table == "risk_assessments":
            assert web.get(tx).json() == {"detail": "internal error"}
    finally:
        with database.begin() as db:
            db.exec_driver_sql(f"ALTER TABLE unavailable_table RENAME TO {table}")
    assert web.get("/health/ready").status_code == 200
