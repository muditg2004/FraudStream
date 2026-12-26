import json
import random
from datetime import UTC, datetime, timedelta
from itertools import islice
from threading import Event
from types import SimpleNamespace

import pytest

from fraudstream.common.events import TransactionEvent
from fraudstream.producer import __main__ as cli
from fraudstream.producer import publisher
from fraudstream.producer.__main__ import parse
from fraudstream.producer.simulation import Simulation, samples

pytestmark = pytest.mark.unit


def replay():
    return Simulation(
        accounts=12,
        seed=21,
        simulation_id="class1",
        start="2026-01-01T05:30:00+05:30",
        anomaly_rate=0.3,
    )


def test_replay():
    state = random.getstate()
    batch = list(islice(samples(replay()), 1000))
    assert batch == list(islice(samples(replay()), 1000))
    assert random.getstate() == state
    assert len({s.event.transaction_id for s in batch}) == 1000
    other = replay().model_copy(update={"simulation_id": "class2"})
    assert {s.event.transaction_id for s in batch}.isdisjoint(
        s.event.transaction_id for s in islice(samples(other), 1000)
    )
    accounts = {s.event.account_id for s in batch}
    assert len(accounts) == 12
    assert accounts.isdisjoint(s.event.account_id for s in islice(samples(other), 1000))
    for label in (True, False):
        events = [s.event for s in batch if s.anomalous is label]
        assert {e.channel for e in events} == {"atm", "online", "pos"}
        assert {e.merchant_category for e in events} == {
            "electronics",
            "groceries",
            "travel",
            "dining",
            "other",
        }
        assert any(10000 < e.amount_minor < 100000 for e in events)
    for i, s in enumerate(batch):
        e = s.event
        assert (
            e.event_time.tzinfo is UTC
            and e.event_time == replay().start + timedelta(milliseconds=i * 100)
        )
        assert e.amount_minor > 0
        assert e.device_id.startswith("DEV-" + e.account_id[4:] + "-")
        assert TransactionEvent.model_validate_json(e.model_dump_json()) == e


@pytest.mark.parametrize("args", [[], ["--continuous", "--tps", "250"]])
def test_live_utc(args):
    config, _, _ = parse(args)
    stream = samples(config)
    for _ in range(10):
        before = datetime.now(UTC)
        event = next(stream).event
        assert before <= event.event_time <= datetime.now(UTC)


@pytest.mark.parametrize(
    "change",
    [dict(seed=999), dict(start=datetime(2024, 1, 1, tzinfo=UTC)), dict(accounts=1)],
)
def test_conflicting_reuse(change):
    original = replay()
    changed = original.model_copy(update=change)
    first = list(islice(samples(original), 20))
    second = list(islice(samples(changed), 20))
    assert [s.event.transaction_id for s in first] == [
        s.event.transaction_id for s in second
    ]
    assert first != second


def test_profiles():
    config = Simulation(accounts=1, seed=1, anomaly_rate=0)
    batch = list(islice(samples(config), 200))
    assert all(not s.anomalous for s in batch)
    assert (
        max(sum(s.event.channel == c for s in batch) for c in ["atm", "online", "pos"])
        > 140
    )
    assert all(s.anomalous for s in islice(samples(Simulation(anomaly_rate=1)), 10))
    assert Simulation().simulation_id != Simulation().simulation_id


@pytest.mark.parametrize(
    "args",
    [
        "--count 0",
        "--count 1 --continuous",
        "--tps nan",
        "--tps 0",
        "--accounts -1",
        "--seed -1",
        "--anomaly-rate 1.1",
        "--anomaly-rate -1",
        "--start 2026-01-01T00:00:00",
        "--start 1234",
    ],
)
def test_invalid(args):
    with pytest.raises(SystemExit) as exc:
        parse(args.split())
    assert exc.value.code == 2


class Fake:
    def __init__(self, full=0, error=None, pending=False):
        self.full = full
        self.error = error
        self.pending = pending
        self.calls = []
        self.time = 0
        self.stop = Event()

    def produce(self, topic, key, value, on_delivery):
        if self.full:
            self.full -= 1
            raise BufferError
        self.calls.append((topic, key, value, on_delivery))

    def poll(self, delay):
        self.time += delay

    def flush(self, timeout):
        assert timeout == 12
        for *_, callback in self.calls:
            assert callback.__self__.queued == len(self.calls)
            if self.pending:
                return len(self.calls)
            callback(self.error, None)
        return 0

    def run(self, monkeypatch, count=1):
        monkeypatch.setattr(publisher, "monotonic", lambda: self.time)
        monkeypatch.setattr(self.stop, "wait", self.poll)
        return publisher.publish(self, "topic", replay(), count, 4, self.stop)


def test_finite(monkeypatch):
    fake = Fake()
    result = fake.run(monkeypatch, 5)
    assert result.generated == result.queued == result.acknowledged == 5
    assert result.successful and result.elapsed_seconds == pytest.approx(1)
    assert result.acknowledged_per_second == pytest.approx(5)
    for (topic, key, value, _), sample in zip(fake.calls, samples(replay())):
        assert topic == "topic" and key == sample.event.account_id.encode()
        assert value == sample.event.model_dump_json().encode()
        assert b"anomalous" not in value and b"class1" not in value


def test_backpressure(monkeypatch):
    assert Fake(full=2).run(monkeypatch).successful
    report = Fake(full=1000).run(monkeypatch)
    assert (
        report.failed == 1
        and report.queued == 0
        and report.elapsed_seconds == pytest.approx(2)
    )


def test_delivery_failure(monkeypatch):
    failed = Fake(error=object()).run(monkeypatch)
    assert failed.failed == 1 and failed.acknowledged == 0 and not failed.successful
    pending = Fake(pending=True).run(monkeypatch)
    assert (
        pending.undelivered == 1
        and pending.acknowledged == 0
        and not pending.successful
    )


def test_partial_flush_exit(monkeypatch, capsys):
    fake = Fake()

    def flush(timeout):
        fake.calls[0][-1](None, None)
        fake.calls[1][-1](object(), None)
        return 1

    monkeypatch.setattr(fake, "flush", flush)
    monkeypatch.setattr(cli, "kafka_producer", lambda servers: fake)
    monkeypatch.setattr(cli, "configure_logging", lambda *args: None)
    monkeypatch.setattr(cli.signal, "signal", lambda *args: None)
    monkeypatch.setattr(
        cli,
        "Settings",
        lambda: SimpleNamespace(
            kafka_bootstrap_servers="local", transaction_topic="test", log_level="INFO"
        ),
    )
    assert cli.main(["--count", "3", "--tps", "100000"]) == 1
    result = json.loads(capsys.readouterr().out)
    assert result["generated"] == result["queued"] == 3
    assert result["acknowledged"] == result["failed"] == result["undelivered"] == 1


def test_shutdown(monkeypatch):
    fake = Fake()

    def interrupt(delay):
        if fake.calls:
            fake.stop.set()

    fake.poll = interrupt
    report = fake.run(monkeypatch, None)
    assert report.acknowledged == 1 and report.successful
