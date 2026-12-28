from hashlib import sha256
from threading import Event
from types import SimpleNamespace
from unittest.mock import Mock

import pytest
from confluent_kafka import KafkaError, KafkaException, TopicPartition
from pydantic import ValidationError
from sqlalchemy.exc import OperationalError, TimeoutError

from fraudstream.common.config import Recovery
from fraudstream.common.events import TransactionEvent
from fraudstream.consumer import dead_letter as dl
from fraudstream.consumer import service, stream
from fraudstream.consumer.recovery import Counters, transient

pytestmark = pytest.mark.unit


@pytest.fixture
def msg(event):
    record = Mock()
    record.topic.return_value = "source"
    record.partition.return_value = 1
    record.offset.return_value = 9
    record.key.return_value = event["account_id"].encode()
    record.value.return_value = TransactionEvent(**event).model_dump_json().encode()
    record.error.return_value = None
    return record


def db_error(code):
    return OperationalError(None, None, SimpleNamespace(sqlstate=code))


@pytest.mark.parametrize(
    "code", ["08006", "08007", "40001", "40P01", "55P03", "57P03", "53300"]
)
def test_retryable(code):
    assert transient(db_error(code))


@pytest.mark.parametrize(
    "error",
    [
        ValueError(),
        RuntimeError(),
        db_error("57014"),
        db_error("23505"),
        db_error("28P01"),
        db_error(None),
    ],
)
def test_internal(msg, error):
    stats = Counters()
    proc = Mock()
    proc.process.side_effect = error
    c = Mock()
    dlq = Mock()
    with pytest.raises(type(error)):
        stream.handle(c, msg, proc, stats, dlq=dlq)
    assert stats.internal_failures == stats.processing_failures == stats.received == 1
    assert stats.retries == stats.invalid == 0
    c.commit.assert_not_called()
    dlq.send.assert_not_called()


@pytest.mark.parametrize("case", ["recover", "interrupt", "budget", "exhaust"])
def test_backoff(msg, case):
    c, proc, stop = Mock(), Mock(), Mock()
    c.commit.return_value = [TopicPartition("source", 1, 10)]
    stats = Counters()
    proc.process.side_effect = [TimeoutError()] * 3 + [
        "HIGH" if case == "recover" else TimeoutError()
    ]
    stop.wait.return_value = case == "interrupt"
    stop.is_set.return_value = case == "interrupt"
    limits = Recovery(
        initial_ms=100, max_ms=150, budget_ms=50 if case == "budget" else 2000
    )

    def run():
        stream.handle(c, msg, proc, stats, stop=stop, limits=limits)

    if case == "recover":
        run()
        assert stats.committed_offsets == stats.alerts == stats.processed == 1
    else:
        with pytest.raises(InterruptedError if case == "interrupt" else TimeoutError):
            run()
        c.commit.assert_not_called()
        assert stats.exhausted == int(case != "interrupt")
    assert stats.received == 1
    assert stats.retries == (3 if case in ("recover", "exhaust") else 0)
    assert [a.args[0] for a in stop.wait.call_args_list] == [0.1, 0.15, 0.15][
        : {"budget": 0, "interrupt": 1}.get(case, 3)
    ]
    assert proc.process.call_count == stats.retries + 1
    assert len({id(call.args[0]) for call in proc.process.call_args_list}) == 1


@pytest.mark.parametrize(
    "payload,code",
    [
        (None, "MISSING_PAYLOAD"),
        (b"\xff", "UTF8"),
        (b"secret{", "JSON"),
        (b'{"secret":true}', "SCHEMA"),
        (b"", "JSON"),
    ],
)
def test_contract(msg, payload, code):
    msg.value.return_value = payload
    with pytest.raises(dl.InvalidRecord) as err:
        dl.decode(msg)
    letter = dl.rejection(msg, err.value)
    assert letter.code == code and letter.transaction_id is None
    assert letter.payload_size == len(payload or b"")
    assert letter.payload_sha256 == (
        sha256(payload).hexdigest() if payload is not None else None
    )
    assert "secret" not in letter.model_dump_json()
    assert letter.rejection_id == dl.rejection(msg, err.value).rejection_id
    for change in [
        dict(schema_version=True),
        dict(source_offset=8),
        dict(description="secret"),
        dict(payload="secret"),
        dict(payload_size=-1),
    ]:
        with pytest.raises(ValidationError):
            dl.DeadLetter(**(letter.model_dump() | change))


@pytest.mark.parametrize("case", ["confirmed", "failed", "timeout", "full"])
def test_delivery(monkeypatch, msg, case):
    msg.key.return_value = None
    c, p = Mock(), Mock()
    stop = Event()
    stats = Counters()
    monkeypatch.setattr(dl, "kafka_producer", lambda *a: p)
    now = iter(i / 10 for i in range(20))
    monkeypatch.setattr(dl, "monotonic", lambda: next(now))
    sender = dl.DeadLetters(
        SimpleNamespace(
            dead_letter_topic="bad",
            recovery=Recovery(dlq_ms=500),
            kafka_bootstrap_servers="unused",
        )
    )

    def poll(t):
        c.commit.assert_not_called()
        stop.set()
        if case in ("confirmed", "failed"):
            p.produce.call_args.kwargs["on_delivery"](
                None if case == "confirmed" else KafkaError(KafkaError._MSG_TIMED_OUT),
                None,
            )

    p.poll.side_effect = poll
    if case == "full":
        p.produce.side_effect = BufferError()

    def run():
        stream.handle(c, msg, Mock(), stats, dlq=sender, stop=stop)

    if case == "confirmed":
        c.commit.return_value = [TopicPartition("source", 1, 10)]
        run()
        assert stats.committed_offsets == stats.dead_lettered == 1
    else:
        with pytest.raises(RuntimeError):
            run()
        assert stats.dlq_failures == 1 and stats.dead_lettered == 0
        c.commit.assert_not_called()
    assert stats.invalid == stats.received == 1 and stop.is_set()
    assert (
        dl.DeadLetter.model_validate_json(p.produce.call_args.kwargs["value"]).code
        == "MISSING_KEY"
    )


@pytest.mark.parametrize("transition", ["lost", "revoked", "stop"])
def test_after_db(msg, transition):
    stats = Counters()
    owner = stream.Ownership(stats)
    parts = [TopicPartition("source", 1)]
    owner.change(parts, "assigned")
    c, proc = Mock(), Mock()
    stop = Event()

    def process(tx):
        if transition == "stop":
            stop.set()
        else:
            owner.change(parts, transition)
        return "LOW"

    proc.process.side_effect = process

    def run():
        stream.handle(c, msg, proc, stats, ownership=owner, stop=stop)

    if transition == "stop":
        c.commit.return_value = [TopicPartition("source", 1, 10)]
        run()
        assert stats.committed_offsets == 1
    else:
        with pytest.raises(RuntimeError):
            run()
        c.commit.assert_not_called()
        assert stats.commit_failures == 1 and stats.revocations + stats.losses == 1
    assert stats.processed == stats.assignments == 1


def test_connectivity(monkeypatch):
    owner = stream.Ownership(Counters())
    monkeypatch.setattr(stream, "monotonic", lambda: 1)
    owner.error(KafkaError(KafkaError._TRANSPORT))
    owner.check()
    monkeypatch.setattr(stream, "monotonic", lambda: 6)
    with pytest.raises(RuntimeError):
        owner.check()
    owner.error(KafkaError(KafkaError._ASSIGNMENT_LOST))
    with pytest.raises(KafkaException):
        owner.check()


def test_poll_shutdown(msg):
    stop = Event()
    c = Mock()

    def poll(t):
        stop.set()
        return msg

    c.poll.side_effect = poll
    stats = Counters()
    stream.consume(c, "source", Mock(), stats, stop)
    assert stats.received == 0
    c.commit.assert_not_called()
    c.close.assert_called_once()


@pytest.mark.parametrize(
    "kwargs",
    [
        dict(initial_ms=3000),
        dict(statement_ms=1000),
        dict(attempts=0),
        dict(pool_seconds=0),
        dict(connect_seconds=0),
        dict(budget_ms=0),
    ],
)
def test_invalid_limits(kwargs):
    with pytest.raises(ValidationError):
        Recovery(**kwargs)


def test_disappeared_collision(msg):
    db = Mock()
    db.get.return_value = None
    proc = Mock()
    proc.process.side_effect = lambda tx: service.confirm_duplicate(db, tx)
    c, dlq = Mock(), Mock()
    stats = Counters()
    with pytest.raises(RuntimeError, match="Missing stored transaction"):
        stream.handle(c, msg, proc, stats, dlq=dlq)
    assert stats.internal_failures == 1 and stats.invalid == stats.retries == 0
    dlq.send.assert_not_called()
    c.commit.assert_not_called()
