from concurrent.futures import ThreadPoolExecutor
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from threading import Event
from time import monotonic
from types import SimpleNamespace
from uuid import uuid4

import pytest
from sqlalchemy import event as sql_event
from sqlalchemy import func, select, text

from fraudstream.common.config import Rules
from fraudstream.common.events import TransactionEvent
from fraudstream.consumer.service import Conflict, Processor
from fraudstream.database.models import (
    AccountState,
    FraudAlert,
    RiskAssessment,
    Transaction,
)
from fraudstream.database.session import session_factory

pytestmark = pytest.mark.integration
NOW = datetime(2026, 1, 1, 12, tzinfo=UTC)


def make(event, seconds=0, amount=100, device="a"):
    return TransactionEvent(
        **(
            event
            | dict(
                transaction_id=uuid4(),
                event_time=NOW + timedelta(seconds=seconds),
                amount_minor=amount,
                device_id=device,
            )
        )
    )


@pytest.fixture
def service(database, event):
    event["account_id"] = uuid4().hex
    predictor = SimpleNamespace(
        model_version="test",
        artifact_sha256="a" * 64,
        threshold=0.5,
        predict=lambda _: 0.0,
    )
    return Processor(session_factory(database), predictor, Rules())


def test_history_and_late(service, event):
    first = make(event, -3601)
    assert service.process(first) == "LOW"
    with service.sessions() as db:
        snap = db.get(RiskAssessment, first.transaction_id).feature_snapshot
        assert snap["device_seen"] is snap["mean_minor"] is snap["amount_ratio"] is None
        assert snap["prior_count"] == snap["count_1h"] == snap["amount_1h_minor"] == 0
        assert (
            db.scalar(
                select(FraudAlert).where(
                    FraudAlert.transaction_id == first.transaction_id
                )
            )
            is None
        )
    for seconds in [-3600, -301, -300, -1]:
        service.process(make(event, seconds))
    service.process(make(event | {"account_id": uuid4().hex}, -10, 999, "b"))
    service.process(make(event, 0, 1000, "b"))
    later = make(event, 1, 999, "b")
    service.process(later)
    with service.sessions() as db:
        original_snapshot = db.get(
            RiskAssessment, later.transaction_id
        ).feature_snapshot
    current = make(event, 0, 300, "b")
    assert service.process(current) == "MEDIUM"
    with service.sessions() as db:
        assert (
            db.get(RiskAssessment, later.transaction_id).feature_snapshot
            == original_snapshot
        )
        assessment = db.get(RiskAssessment, current.transaction_id)
        h = assessment.feature_snapshot
        assert (
            h["prior_count"],
            h["count_5m"],
            h["count_1h"],
            h["amount_1h_minor"],
        ) == (5, 2, 4, 400)
        assert Decimal(h["mean_minor"]) == 100 and Decimal(h["amount_ratio"]) == 3
        assert h["device_seen"] is False and h["late_event"]
        assert db.get(Transaction, current.transaction_id).late_event
        assert (
            db.get(AccountState, current.account_id).max_event_time == later.event_time
        )
        assert (
            db.get(RiskAssessment, later.transaction_id).feature_snapshot["prior_count"]
            == 6
        )
        assert (
            assessment.scoring_policy_version == "hybrid-v1"
            and assessment.model_version == "test"
        )
        assert (
            db.scalar(
                select(FraudAlert).where(
                    FraudAlert.transaction_id == current.transaction_id
                )
            ).risk_level
            == "MEDIUM"
        )
    service.predictor.predict = lambda _: 0.5
    high = make(event, 2, 5000)
    assert service.process(high) == "HIGH"
    with service.sessions() as db:
        assert db.get(RiskAssessment, high.transaction_id).feature_snapshot[
            "device_seen"
        ]
        assert (
            db.scalar(
                select(FraudAlert).where(
                    FraudAlert.transaction_id == high.transaction_id
                )
            ).risk_level
            == "HIGH"
        )


def test_duplicate_race(service, event):
    tx = make(event)
    service.predictor.predict = lambda _: 0.75
    with ThreadPoolExecutor(2) as pool:
        results = list(pool.map(service.process, [tx, tx]))
    assert results.count(None) == results.count("MEDIUM") == 1
    with service.sessions() as db:
        updated = db.get(AccountState, tx.account_id).updated_at
    assert service.process(tx) is None
    with pytest.raises(Conflict):
        service.process(tx.model_copy(update={"amount_minor": 999}))
    with service.sessions() as db:
        assert db.get(Transaction, tx.transaction_id).amount_minor == 100
        assert db.get(AccountState, tx.account_id).updated_at == updated
        for table in [RiskAssessment, FraudAlert]:
            assert (
                db.scalar(
                    select(func.count())
                    .select_from(table)
                    .where(table.transaction_id == tx.transaction_id)
                )
                == 1
            )


def test_parallel_account(service, event):
    entered, release = Event(), Event()
    service.process(make(event, -1))
    first, second = make(event), make(event, 1)

    def predict(tx):
        if tx == first:
            entered.set()
            assert release.wait(20)
        return 0.0

    service.predictor.predict = predict
    with ThreadPoolExecutor(2) as pool:
        one = pool.submit(service.process, first)
        assert entered.wait(10)
        two = pool.submit(service.process, second)
        try:
            with service.sessions() as observer:
                assert (
                    observer.scalar(text("show transaction_isolation"))
                    == "read committed"
                )
                deadline = monotonic() + 10
                while not observer.scalar(
                    text("""
                    SELECT EXISTS (SELECT 1 FROM pg_stat_activity
                      WHERE datname=current_database()
                      AND cardinality(pg_blocking_pids(pid))>0)
                """)
                ):
                    assert monotonic() < deadline, "Second writer did not block"
                    observer.execute(text("SELECT pg_stat_clear_snapshot()"))
        finally:
            release.set()
        assert one.result() == two.result() == "LOW"
    with service.sessions() as db:
        assert (
            db.get(RiskAssessment, second.transaction_id).feature_snapshot[
                "prior_count"
            ]
            == 2
        )
        assert (
            db.get(AccountState, second.account_id).max_event_time == second.event_time
        )


@pytest.mark.parametrize("existing", [False, True])
def test_rollback_after_writes(database, service, event, existing):
    tx = make(event)
    if existing:
        service.process(make(event, -1))
        with service.sessions() as db:
            before = db.get(AccountState, tx.account_id).updated_at
    service.predictor.predict = lambda _: 0.8

    def fail(conn, cursor, statement, *args):
        if statement.startswith("UPDATE account_state"):
            raise RuntimeError("injected after state update")

    sql_event.listen(database, "after_cursor_execute", fail)
    try:
        with pytest.raises(RuntimeError, match="injected"):
            service.process(tx)
    finally:
        sql_event.remove(database, "after_cursor_execute", fail)
    with service.sessions() as db:
        state = db.get(AccountState, tx.account_id)
        if existing:
            assert (
                state.updated_at == before
                and state.max_event_time == NOW - timedelta(seconds=1)
            )
        else:
            assert state is None
        assert db.get(Transaction, tx.transaction_id) is None
        assert db.get(RiskAssessment, tx.transaction_id) is None
        assert (
            db.scalar(
                select(FraudAlert).where(FraudAlert.transaction_id == tx.transaction_id)
            )
            is None
        )


@pytest.mark.parametrize(
    "damage",
    [
        "missing_state",
        "behind",
        "missing_assessment",
        "missing_alert",
        "wrong_level",
        "wrong_reasons",
        "extra_alert",
    ],
)
def test_incomplete_duplicate(service, event, damage):
    tx = make(event)
    if damage != "extra_alert":
        service.predictor.predict = lambda _: 0.75
    service.process(tx)
    with service.sessions.begin() as db:
        state = db.get(AccountState, tx.account_id)
        alert = db.scalar(
            select(FraudAlert).where(FraudAlert.transaction_id == tx.transaction_id)
        )
        if damage == "missing_state":
            db.delete(state)
        elif damage == "behind":
            state.max_event_time -= timedelta(seconds=1)
        elif damage == "extra_alert":
            db.add(
                FraudAlert(
                    alert_id=uuid4(),
                    transaction_id=tx.transaction_id,
                    risk_level="HIGH",
                    reasons=[],
                )
            )
        elif damage == "wrong_level":
            alert.risk_level = "HIGH"
        elif damage == "wrong_reasons":
            alert.reasons = []
        else:
            db.delete(alert)
            if damage == "missing_assessment":
                db.flush()
                db.delete(db.get(RiskAssessment, tx.transaction_id))
    with pytest.raises(RuntimeError, match="Incomplete"):
        service.process(tx)


def test_fractional_history(service, event):
    for index, amount in enumerate([100, 101, 103]):
        service.process(make(event, index, amount))
    tx = make(event, 3, 200)
    service.process(tx)
    with service.sessions() as db:
        h = db.get(RiskAssessment, tx.transaction_id).feature_snapshot
        assert h["mean_minor"] == str(Decimal(304) / 3)
        assert h["amount_ratio"] == str(Decimal(600) / 304)
        assert h["amount_1h_minor"] == 304
