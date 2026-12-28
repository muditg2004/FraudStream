from itertools import islice
from threading import Event, Timer
from uuid import uuid4

import pytest
from confluent_kafka import TopicPartition
from confluent_kafka.admin import AdminClient, NewTopic
from sqlalchemy import select

from fraudstream.common.config import Settings
from fraudstream.consumer.service import Conflict, Processor
from fraudstream.consumer.stream import Counters, InvalidRecord, client, consume
from fraudstream.database.models import FraudAlert, RiskAssessment, Transaction
from fraudstream.database.session import session_factory
from fraudstream.detection.inference import Predictor
from fraudstream.ml.data import Config
from fraudstream.ml.train import train
from fraudstream.producer.publisher import kafka_producer
from fraudstream.producer.simulation import Simulation, samples

pytestmark = pytest.mark.integration


@pytest.fixture(scope="module")
def predictor(tmp_path_factory):
    path = tmp_path_factory.mktemp("consumer")
    train(Config(size=3000, accounts=150, anomaly_rate=0.05), path)
    return Predictor(path)


@pytest.fixture
def isolated():
    name = "consumer-" + uuid4().hex
    settings = Settings(transaction_topic=name, consumer_group_id=name)
    admin = AdminClient({"bootstrap.servers": settings.kafka_bootstrap_servers})
    admin.create_topics([NewTopic(name, num_partitions=1, replication_factor=1)])[
        name
    ].result(timeout=20)
    try:
        yield settings
    finally:
        admin.delete_topics([name])[name].result(timeout=20)


def run_until_failure(settings, processor, stats):
    stop = Event()
    timeout = Timer(45, stop.set)
    timeout.start()
    try:
        consume(client(settings), settings.transaction_topic, processor, stats, stop)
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
    with pytest.raises(InvalidRecord, match="key"):
        run_until_failure(isolated, processor, stats)
    assert (
        stats.received == 9
        and stats.processed == 7
        and stats.duplicates == stats.invalid == 1
    )
    assert position(isolated) == stats.committed_offsets == 8
    with processor.sessions() as db:
        alerts = 0
        for i, tx in enumerate(events[:7]):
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
        for tx in events[7:]:
            assert db.get(Transaction, tx.transaction_id) is None


@pytest.mark.parametrize("failure", ["conflict", "inference", "incomplete"])
def test_failed_record(database, predictor, isolated, failure, monkeypatch):
    tx = next(samples(Simulation())).event
    processor = Processor(session_factory(database), predictor, isolated.rules)
    if failure == "conflict":
        processor.process(tx.model_copy(update={"amount_minor": tx.amount_minor + 1}))
        expected = Conflict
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
    with pytest.raises(expected):
        run_until_failure(isolated, processor, stats)
    assert stats.committed_offsets == stats.processed == 0
    assert stats.invalid + stats.processing_failures == 1
    assert position(isolated) < 0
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
