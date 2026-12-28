import json
from concurrent.futures import ThreadPoolExecutor
from itertools import islice
from threading import Event, Timer
from time import monotonic
from uuid import uuid4

import pytest
from confluent_kafka import TopicPartition
from confluent_kafka.admin import AdminClient, NewTopic
from fastapi.testclient import TestClient
from psycopg.errors import TransactionResolutionUnknown
from sqlalchemy import event as sql_event
from sqlalchemy import select
from sqlalchemy.exc import DBAPIError, OperationalError

from fraudstream.api.main import create_app
from fraudstream.common.config import Recovery, Settings
from fraudstream.consumer.dead_letter import DeadLetter, DeadLetters
from fraudstream.consumer.service import Processor
from fraudstream.consumer.stream import Counters, Ownership, client, consume
from fraudstream.database.models import (
    AccountState,
    FraudAlert,
    RiskAssessment,
    Transaction,
)
from fraudstream.database.session import consumer_engine, session_factory
from fraudstream.detection.inference import Predictor
from fraudstream.ml.data import Config
from fraudstream.ml.train import train
from fraudstream.producer.publisher import kafka_producer
from fraudstream.producer.publisher import publish as publish_stream
from fraudstream.producer.simulation import Simulation, samples

pytestmark = pytest.mark.integration


@pytest.fixture(scope="module")
def predictor(tmp_path_factory):
    path = tmp_path_factory.mktemp("consumer")
    train(Config(size=3000, accounts=150, anomaly_rate=0.05), path)
    return Predictor(path)


@pytest.fixture
def isolated(request):
    name = "consumer-" + uuid4().hex
    settings = Settings(
        transaction_topic=name, consumer_group_id=name, dead_letter_topic=name + "-dlq"
    )
    admin = AdminClient({"bootstrap.servers": settings.kafka_bootstrap_servers})
    names = [name, settings.dead_letter_topic]
    for f in admin.create_topics(
        [
            NewTopic(
                t,
                num_partitions=getattr(request, "param", 1) if t == name else 1,
                replication_factor=1,
            )
            for t in names
        ]
    ).values():
        f.result(timeout=20)
    try:
        yield settings
    finally:
        for f in admin.delete_topics(names).values():
            f.result(timeout=20)


def run_until_failure(
    settings, processor, stats, count=None, dlq=None, wrapper=lambda c: c
):
    stop = Event()
    timeout = Timer(45, stop.set)
    timeout.start()
    try:
        consume(
            wrapper(client(settings)),
            settings.transaction_topic,
            processor,
            stats,
            stop,
            count,
            dlq=dlq or DeadLetters(settings),
            limits=settings.recovery,
        )
        assert not stop.is_set()
    finally:
        timeout.cancel()


def position(settings):
    reader = client(settings)
    try:
        return reader.committed(
            [TopicPartition(settings.transaction_topic, 0)], timeout=15
        )[0].offset
    finally:
        reader.close()


def letters(settings):
    reader = client(settings)
    try:
        tp = TopicPartition(settings.dead_letter_topic, 0, 0)
        reader.assign([tp])
        size = reader.get_watermark_offsets(tp, timeout=10)[1]
        return [
            DeadLetter.model_validate_json(reader.poll(10).value()) for _ in range(size)
        ]
    finally:
        reader.close()


def test_key_and_commit(database, predictor, isolated):
    events = [
        s.event
        for s in islice(
            samples(Simulation(accounts=1, seed=7, start="2026-01-01T00:00:00Z")), 9
        )
    ]
    producer = kafka_producer(isolated.kafka_bootstrap_servers)
    for tx in [*events[:7], events[0], *events[7:]]:
        key = b"bad" if tx == events[7] else tx.account_id.encode()
        producer.produce(
            isolated.transaction_topic, key=key, value=tx.model_dump_json().encode()
        )
    assert producer.flush(15) == 0
    processor = Processor(session_factory(database), predictor, isolated.rules)
    stats = Counters()
    run_until_failure(isolated, processor, stats, 10)
    assert (
        stats.received == 10
        and stats.processed == 8
        and stats.duplicates == stats.invalid == 1
    )
    assert position(isolated) == stats.committed_offsets == 10
    (letter,) = letters(isolated)
    assert (
        letter.code == "KEY" and letter.source_offset == 8 and stats.dead_lettered == 1
    )
    with processor.sessions() as db:
        alerts = 0
        for i, tx in enumerate([*events[:7], events[8]]):
            row = db.get(RiskAssessment, tx.transaction_id)
            assert row.ml_probability == pytest.approx(predictor.predict(tx))
            assert (
                row.model_version == predictor.model_version
                and row.feature_snapshot["ml_threshold"] == predictor.threshold
            )
            assert row.feature_snapshot["prior_count"] == i
            assert row.feature_snapshot["rules"] == isolated.rules.model_dump()
            assert row.feature_snapshot["artifact_sha256"] == predictor.artifact_sha256
            alert = db.scalar(
                select(FraudAlert).where(FraudAlert.transaction_id == tx.transaction_id)
            )
            assert (alert is not None) == (row.risk_level != "LOW")
            alerts += int(alert is not None)
        assert alerts == stats.alerts and alerts >= 2
        assert db.get(Transaction, events[7].transaction_id) is None


@pytest.mark.parametrize("failure", ["conflict", "inference", "incomplete"])
def test_failed_record(database, predictor, isolated, failure, monkeypatch):
    tx = next(samples(Simulation())).event
    processor = Processor(session_factory(database), predictor, isolated.rules)
    if failure == "conflict":
        processor.process(tx.model_copy(update={"amount_minor": tx.amount_minor + 1}))
    elif failure == "incomplete":
        processor.process(tx)
        with processor.sessions.begin() as db:
            row = db.get(RiskAssessment, tx.transaction_id)
            row.feature_snapshot = {}
        expected = ValueError
    else:

        def fail(_):
            raise RuntimeError("injected")

        monkeypatch.setattr(predictor, "predict", fail)
        expected = RuntimeError
    producer = kafka_producer(isolated.kafka_bootstrap_servers)
    producer.produce(
        isolated.transaction_topic,
        key=tx.account_id.encode(),
        value=tx.model_dump_json().encode(),
    )
    assert producer.flush(15) == 0
    stats = Counters()
    if failure == "conflict":
        run_until_failure(isolated, processor, stats, 1)
        assert position(isolated) == stats.committed_offsets == stats.dead_lettered == 1
        (letter,) = letters(isolated)
        assert letter.code == "CONFLICT" and letter.transaction_id == tx.transaction_id
    else:
        with pytest.raises(expected):
            run_until_failure(isolated, processor, stats)
        assert position(isolated) < 0 and stats.committed_offsets == 0
        assert not letters(isolated)
    assert stats.processed == 0
    assert stats.invalid + stats.processing_failures == 1
    with processor.sessions() as db:
        stored = db.get(Transaction, tx.transaction_id)
        if failure == "conflict":
            assert stored.amount_minor == tx.amount_minor + 1
        elif failure == "incomplete":
            assert (
                stored.amount_minor == tx.amount_minor
                and stats.processing_failures == 1
            )
        else:
            assert stored is None


def publish(settings, events):
    p = kafka_producer(settings.kafka_bootstrap_servers)
    errors = []
    for tx in events:
        p.produce(
            settings.transaction_topic,
            key=tx.account_id.encode(),
            value=tx.model_dump_json().encode(),
            on_delivery=lambda e, m: errors.append(e),
        )
    assert p.flush(10) == 0 and errors == [None] * len(events)


@pytest.mark.parametrize(
    "case", ["rollback", "uncommitted", "committed", "dlq", "unavailable"]
)
def test_restart(database, predictor, isolated, case, monkeypatch):
    monkeypatch.setattr(predictor, "predict", lambda tx: 1.0)
    proc = Processor(session_factory(database), predictor, isolated.rules)
    tx, next_tx = [
        s.event
        for s in islice(
            samples(Simulation(accounts=1, start="2026-01-01T00:00:00Z")), 2
        )
    ]
    rejected = case in ("dlq", "unavailable")
    if rejected:
        p = kafka_producer(isolated.kafka_bootstrap_servers)
        p.produce(isolated.transaction_topic, key=b"x", value=b"{")
        assert p.flush(10) == 0
    publish(isolated, [next_tx] if rejected else [tx, next_tx])
    stats = Counters()

    class LostResponse:
        def __init__(self, c):
            self.inner = c

        def __getattr__(self, k):
            return getattr(self.inner, k)

        def commit(self, **kw):
            if case == "committed":
                self.inner.commit(**kw)
            raise RuntimeError("lost response")

    def abort(session):
        session.flush()
        assert session.get(RiskAssessment, tx.transaction_id)
        raise RuntimeError("before commit")

    if case == "rollback":
        sql_event.listen(proc.sessions, "before_commit", abort, once=True)
        with pytest.raises(RuntimeError, match="before commit"):
            run_until_failure(isolated, proc, stats)
    elif case == "unavailable":
        missing = isolated.model_copy(
            update={
                "dead_letter_topic": isolated.dead_letter_topic + "-missing",
                "recovery": Recovery(dlq_ms=800),
            }
        )
        with pytest.raises(RuntimeError, match="DLQ"):
            run_until_failure(isolated, proc, stats, dlq=DeadLetters(missing))
        assert stats.dlq_failures == 1 and not letters(isolated)
    else:
        with pytest.raises(RuntimeError, match="lost response"):
            run_until_failure(isolated, proc, stats, wrapper=LostResponse)
        assert stats.commit_failures == 1
    assert stats.received == 1 and stats.committed_offsets == 0
    assert position(isolated) == 1 if case == "committed" else position(isolated) < 0

    def snapshot():
        with proc.sessions() as db:
            assert db.get(Transaction, next_tx.transaction_id) is None
            rows = [
                db.get(Transaction, tx.transaction_id),
                db.get(RiskAssessment, tx.transaction_id),
                db.get(AccountState, tx.account_id),
                db.scalars(
                    select(FraudAlert).where(
                        FraudAlert.transaction_id == tx.transaction_id
                    )
                ).one_or_none(),
            ]
            if rejected or case == "rollback":
                assert not any(rows)
                return
            assert all(rows)
            return rows[2].updated_at, rows[1].feature_snapshot, rows[3].alert_id

    before = snapshot()
    stats = Counters()
    run_until_failure(isolated, proc, stats, 1)
    if case == "uncommitted":
        assert stats.duplicates == 1 and stats.alerts == 0 and snapshot() == before
    if case == "committed":
        assert stats.duplicates == 0
    else:
        run_until_failure(isolated, proc, Counters(), 1)
    assert position(isolated) == 2
    dlq = letters(isolated)
    assert len(dlq) == (2 if case == "dlq" else int(rejected))
    assert len({d.rejection_id for d in dlq}) == int(rejected)
    with proc.sessions() as db:
        assert db.get(RiskAssessment, next_tx.transaction_id).feature_snapshot[
            "prior_count"
        ] == int(not rejected)


def test_timeouts(database, predictor, isolated):
    limits = Recovery(lock_ms=400, statement_ms=800, attempts=2, initial_ms=20)
    cfg = isolated.model_copy(
        update={"postgres_db": database.url.database, "recovery": limits}
    )
    engine = consumer_engine(cfg)
    proc = Processor(session_factory(engine), predictor, cfg.rules)
    first, second = [
        s.event
        for s in islice(
            samples(Simulation(accounts=1, start="2026-01-01T00:00:00Z")), 2
        )
    ]
    try:
        with pytest.raises(DBAPIError) as ex, engine.begin() as conn:
            conn.exec_driver_sql("SELECT pg_sleep(2)")
        assert ex.value.orig.sqlstate == "57014"
        proc.process(first)
        publish(cfg, [second])
        with session_factory(database)() as blocker:
            blocker.get(AccountState, first.account_id, with_for_update=True)
            stats = Counters()
            with pytest.raises(DBAPIError) as ex:
                run_until_failure(cfg, proc, stats)
            assert ex.value.orig.sqlstate == "55P03"
            assert stats.exhausted == stats.retries == 1 and position(cfg) < 0
            assert engine.pool.checkedout() == 0 and not letters(cfg)

            # Observe an actual blocked query before requesting shutdown.
            stop = Event()
            stats = Counters()
            with ThreadPoolExecutor(1) as pool:
                future = pool.submit(
                    consume,
                    client(cfg),
                    cfg.transaction_topic,
                    proc,
                    stats,
                    stop,
                    1,
                    limits=limits,
                )
                try:
                    deadline = monotonic() + 20
                    with database.connect().execution_options(
                        isolation_level="AUTOCOMMIT"
                    ) as monitor:
                        while not monitor.exec_driver_sql(
                            "SELECT EXISTS(SELECT FROM pg_stat_activity WHERE datname=current_database() AND wait_event_type='Lock')"
                        ).scalar():
                            assert monotonic() < deadline
                            Event().wait(0.02)
                finally:
                    stop.set()
                with pytest.raises(InterruptedError):
                    future.result(10)
            assert (
                position(cfg) < 0
                and stats.retries == 0
                and stats.transient_failures == 1
            )
            assert engine.pool.checkedout() == 0

            class Release(Event):
                def wait(self, timeout):
                    assert engine.pool.checkedout() == 0
                    blocker.rollback()
                    return super().wait(timeout)

            stats = Counters()
            stop = Release()
            timer = Timer(30, stop.set)
            timer.start()
            try:
                consume(
                    client(cfg),
                    cfg.transaction_topic,
                    proc,
                    stats,
                    stop,
                    1,
                    limits=limits,
                )
            finally:
                timer.cancel()
            assert (
                stats.received == stats.retries == stats.processed == position(cfg) == 1
            )
    finally:
        engine.dispose()


@pytest.mark.parametrize("isolated", [3], indirect=True)
def test_group(database, predictor, isolated):
    events = [
        s.event
        for s in islice(
            samples(Simulation(accounts=25, seed=91, start="2026-01-01T00:00:00Z")), 60
        )
    ]
    proc = Processor(session_factory(database), predictor, isolated.rules)
    reader = client(isolated)
    topic = isolated.transaction_topic
    workers = []

    def launch():
        stats = Counters()
        owner = Ownership(stats)
        stop = Event()
        future = pool.submit(
            consume, client(isolated, owner), topic, proc, stats, stop, ownership=owner
        )
        workers.append((stop, future))
        return owner

    def wait(check):
        deadline = monotonic() + 45
        while not check():
            for _, f in workers:
                if f.done():
                    f.result()
            assert monotonic() < deadline
            Event().wait(0.05)

    all_parts = {(topic, i) for i in range(3)}

    def split():
        a, b = one.active.copy(), two.active.copy()
        return a and b and not a & b and a | b == all_parts

    with ThreadPoolExecutor(2) as pool:
        try:
            one = launch()
            wait(lambda: one.active == all_parts)
            two = launch()
            wait(split)
            publish(isolated, events[:30])
            wait(
                lambda: one.stats.committed_offsets + two.stats.committed_offsets == 30
            )
            assert min(one.stats.processed, two.stats.processed) > 0
            workers[1][0].set()
            workers[1][1].result(15)
            wait(lambda: one.active == all_parts)
            assert one.stats.revocations and two.stats.revocations
            previous = two.stats.processed
            two = launch()
            wait(split)
            publish(isolated, events[30:])
            wait(
                lambda: one.stats.committed_offsets
                + previous
                + two.stats.committed_offsets
                == 60
            )
            parts = [TopicPartition(topic, i) for i in range(3)]
            high = [reader.get_watermark_offsets(p, timeout=10)[1] for p in parts]
            assert min(high) > 0 and sum(high) == 60
            assert [p.offset for p in reader.committed(parts, timeout=10)] == high
            with proc.sessions() as db:
                history = {}
                for tx in events:
                    row = db.get(RiskAssessment, tx.transaction_id)
                    assert row.feature_snapshot["prior_count"] == history.get(
                        tx.account_id, 0
                    )
                    history[tx.account_id] = history.get(tx.account_id, 0) + 1
                    alert = db.scalars(
                        select(FraudAlert).where(
                            FraudAlert.transaction_id == tx.transaction_id
                        )
                    ).one_or_none()
                    assert bool(alert) == (row.risk_level != "LOW")
        finally:
            for stop, _ in workers:
                stop.set()
            reader.close()
            for _, f in workers:
                f.result(20)


def test_uncertain_database_commit(database, predictor, isolated, monkeypatch):
    tx = next(samples(Simulation())).event
    monkeypatch.setattr(predictor, "predict", lambda tx: 1.0)
    proc = Processor(session_factory(database), predictor, isolated.rules)
    sessions = []

    def remember(session):
        sessions.append(session)

    def lost_response(session):
        raise OperationalError(None, None, TransactionResolutionUnknown())

    sql_event.listen(proc.sessions, "before_commit", remember)
    sql_event.listen(proc.sessions, "after_commit", lost_response, once=True)
    publish(isolated, [tx])
    stats = Counters()
    run_until_failure(isolated, proc, stats, 1)
    assert len(sessions) == 2 and sessions[0] is not sessions[1]
    assert (
        stats.received == stats.retries == stats.duplicates == position(isolated) == 1
    )
    assert stats.processed == stats.invalid == 0 and not letters(isolated)
    with proc.sessions() as db:
        assert (
            db.get(RiskAssessment, tx.transaction_id).feature_snapshot["prior_count"]
            == 0
        )
        assert db.scalars(
            select(FraudAlert).where(FraudAlert.transaction_id == tx.transaction_id)
        ).one()


def test_stream_to_rest(database, predictor, isolated):
    simulation = Simulation(seed=84, accounts=1, start="2026-12-01T00:00:00Z")
    expected = [s.event for s in islice(samples(simulation), 12)]
    report = publish_stream(
        kafka_producer(isolated.kafka_bootstrap_servers),
        isolated.transaction_topic,
        simulation,
        12,
        100,
        Event(),
    )
    assert report.acknowledged == 12
    proc = Processor(session_factory(database), predictor, isolated.rules)
    counters = Counters()
    run_until_failure(isolated, proc, counters, 12)
    assert counters.processed == position(isolated) == 12
    with TestClient(create_app(database)) as http:
        account = expected[0].account_id
        page = http.get("/api/v1/transactions", params={"account_id": account}).json()
        assert {x["transaction_id"] for x in page["items"]} == {
            str(x.transaction_id) for x in expected
        }
        item = http.get(f"/api/v1/transactions/{expected[-1].transaction_id}").json()
        assert item["feature_snapshot"]["prior_count"] == 11
        assert item["feature_snapshot"]["artifact_sha256"] == predictor.artifact_sha256
        assert item["risk_level"] == "HIGH"
        assert http.get("/api/v1/alerts/" + item["alert_id"]).json() == item


def test_null_identifiers(database, predictor, isolated):
    tx = next(samples(Simulation())).event
    p = kafka_producer(isolated.kafka_bootstrap_servers)
    errors = []
    for field in ["account_id", "merchant_id", "device_id"]:
        raw = tx.model_dump(mode="json") | {field: "bad\x00value"}
        p.produce(
            isolated.transaction_topic,
            key=raw["account_id"].encode(),
            value=json.dumps(raw).encode(),
            on_delivery=lambda e, m: errors.append(e),
        )
    assert p.flush(10) == 0 and errors == [None] * 3
    publish(isolated, [tx])
    proc = Processor(session_factory(database), predictor, isolated.rules)
    counters = Counters()
    run_until_failure(isolated, proc, counters, 4)
    assert counters.dead_lettered == counters.invalid == 3
    assert counters.committed_offsets == position(isolated) == 4
    assert counters.processed == 1 and counters.retries == 0
    assert [(d.source_offset, d.code) for d in letters(isolated)] == [
        (i, "SCHEMA") for i in range(3)
    ]
    with proc.sessions() as db:
        assert db.get(RiskAssessment, tx.transaction_id)
