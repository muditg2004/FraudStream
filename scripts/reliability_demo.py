"""Destructive service interruptions ONLY in a dedicated, empty fsm5lab project."""

import json
import os
import subprocess
import sys
from itertools import islice
from time import monotonic, sleep

from confluent_kafka import TopicPartition
from confluent_kafka.admin import AdminClient

from fraudstream.common.config import Settings
from fraudstream.consumer.dead_letter import DeadLetter
from fraudstream.consumer.stream import client
from fraudstream.database.session import make_engine
from fraudstream.producer.publisher import kafka_producer
from fraudstream.producer.simulation import Simulation, samples

S = Settings()
TOPIC = S.transaction_topic
GROUP = S.consumer_group_id
COMPOSE = ["compose", "-p", "fsm5lab"]
engine = make_engine(S)
workers = set()


def docker(*args, timeout=90):
    return subprocess.check_output(
        ["docker", *args], timeout=timeout, text=True
    ).strip()


def wait(check, seconds=90):
    end = monotonic() + seconds
    while monotonic() < end:
        result = check()
        if result:
            return result
        sleep(0.25)
    raise TimeoutError("Condition not reached")


def group(n):
    admin = AdminClient({"bootstrap.servers": S.kafka_bootstrap_servers})

    def assignment():
        info = admin.describe_consumer_groups([GROUP], request_timeout=10)[
            GROUP
        ].result(12)
        parts = [
            sorted(t.partition for t in m.assignment.topic_partitions)
            for m in info.members
        ]
        if len(parts) == n and all(parts) and sorted(sum(parts, [])) == [0, 1, 2]:
            return parts

    print("assignment", wait(assignment), flush=True)


def start():
    cid = docker(*COMPOSE, "run", "-d", "--no-deps", "consumer")
    workers.add(cid)
    return cid


def finish(cid, stop=False):
    if stop:
        docker("stop", "-t", "30", cid)
    code = docker("wait", cid, timeout=50)
    lines = docker("logs", cid).splitlines()
    print("worker", cid[:10], code, lines[-1:] or "no report", flush=True)
    docker("rm", cid)
    workers.remove(cid)
    return int(code)


def offsets(reader):
    return [
        max(0, p.offset)
        for p in reader.committed(
            [TopicPartition(TOPIC, i) for i in range(3)], timeout=10
        )
    ]


def ends(reader):
    return [
        reader.get_watermark_offsets(TopicPartition(TOPIC, i), timeout=10)[1]
        for i in range(3)
    ]


def caught_up(reader):
    target = ends(reader)
    wait(lambda: offsets(reader) == target, 150)
    print("confirmed", target, flush=True)


def send(events, invalid=False):
    p = kafka_producer(S.kafka_bootstrap_servers)
    errors = []

    def ack(error, msg):
        if error:
            errors.append(error)

    for tx in events:
        p.produce(
            TOPIC,
            key=tx.account_id.encode(),
            value=tx.model_dump_json().encode(),
            on_delivery=ack,
        )
    if invalid:
        for key, value in [
            (b"bad", b"{"),
            (b"wrong", events[0].model_dump_json().encode()),
            (b"x", None),
        ]:
            p.produce(TOPIC, key=key, value=value, on_delivery=ack)
    assert p.flush(15) == 0 and not errors


def counts():
    with engine.connect() as db:
        return tuple(
            db.exec_driver_sql(
                "SELECT (SELECT count(*) FROM transactions),(SELECT count(*) FROM risk_assessments),(SELECT count(*) FROM fraud_alerts),(SELECT count(*) FROM account_state)"
            ).one()
        )


def verify(events):
    with engine.connect() as db:
        rows = db.exec_driver_sql("""SELECT t.transaction_id,t.account_id,t.event_time,
        a.feature_snapshot->>'prior_count',a.risk_level,f.risk_level
        FROM transactions t JOIN risk_assessments a USING(transaction_id)
        LEFT JOIN fraud_alerts f USING(transaction_id) ORDER BY t.event_time""").all()
        assert {r[0] for r in rows} == {e.transaction_id for e in events}
        history = {}
        for _, account, ts, n, level, alert in rows:
            assert int(n) == history.get(account, 0)
            assert alert == (None if level == "LOW" else level)
            history[account] = int(n) + 1
        assert not db.exec_driver_sql("""SELECT 1 FROM account_state s JOIN
        (SELECT account_id,max(event_time) AS latest FROM transactions GROUP BY account_id) t
        USING(account_id) WHERE s.max_event_time<>t.latest""").first()
    result = counts()
    assert result == (
        len(events),
        len(events),
        sum(bool(r[-1]) for r in rows),
        len(history),
    )
    print("rows", result, flush=True)


def crash():
    # Test-only hard exit at the source-commit call, after real processing.
    from fraudstream.consumer import __main__ as app

    class Boundary:
        def __init__(self, *args):
            self.inner = client(*args)

        def __getattr__(self, key):
            return getattr(self.inner, key)

        def commit(self, **kwargs):
            os._exit(71)

    app.client = Boundary
    sys.exit(app.main(["--count", "1"]))


def require_lab():
    if (
        os.getenv("COMPOSE_PROJECT_NAME") != "fsm5lab"
        or S.kafka_bootstrap_servers != "127.0.0.1:9092"
        or S.postgres_host != "127.0.0.1"
        or S.postgres_port != 5432
    ):
        raise RuntimeError("Use dedicated fsm5lab and default host endpoints")
    for service, port, volume, target in (
        ("postgres", 5432, "fsm5lab_pgdata", "/var/lib/postgresql/data"),
        ("kafka", 9092, "fsm5lab_kdata", "/var/lib/kafka/data"),
    ):
        cid = docker(*COMPOSE, "ps", "-q", service)
        if (
            not cid
            or docker(*COMPOSE, "port", service, str(port)) != f"127.0.0.1:{port}"
            or not any(
                m["Destination"] == target and m.get("Name") == volume
                for m in json.loads(
                    docker("inspect", "--format", "{{json .Mounts}}", cid)
                )
            )
        ):
            raise RuntimeError("Expected dedicated lab port and volume")


def demo():
    reader = client(S)
    if (
        counts() != (0, 0, 0, 0)
        or any(ends(reader))
        or reader.get_watermark_offsets(
            TopicPartition(S.dead_letter_topic, 0), timeout=10
        )[1]
    ):
        raise RuntimeError("Expected empty disposable infrastructure")
    events = [
        s.event
        for s in islice(
            samples(
                Simulation(
                    seed=84,
                    accounts=40,
                    simulation_id="lab5",
                    start="2026-12-01T00:00:00Z",
                )
            ),
            302,
        )
    ]
    send(events[:1])
    result = subprocess.run([sys.executable, __file__, "boundary"], timeout=60)
    assert result.returncode == 71 and not any(offsets(reader))
    print("hard exit", counts(), "offsets", offsets(reader), flush=True)
    verify(events[:1])

    def last_update():
        with engine.connect() as db:
            return db.exec_driver_sql(
                "SELECT updated_at FROM account_state"
            ).scalar_one()

    original_update = last_update()
    t = monotonic()
    first = start()
    group(1)
    caught_up(reader)
    verify(events[:1])
    assert last_update() == original_update
    print("crash restart seconds", monotonic() - t, flush=True)
    second = start()
    group(2)
    send(events[1:300])
    caught_up(reader)
    send(
        [
            events[0],
            events[1],
            events[2].model_copy(update={"amount_minor": events[2].amount_minor + 1}),
        ],
        True,
    )
    caught_up(reader)
    verify(events[:300])
    assert finish(second, True) == 0
    group(1)
    before = offsets(reader)
    t = monotonic()
    docker(*COMPOSE, "stop", "postgres")
    try:
        send(events[300:301])
        assert finish(first) != 0
        assert offsets(reader) == before
        print(
            "PostgreSQL down, unchanged", before, "seconds", monotonic() - t, flush=True
        )
    finally:
        restore = monotonic()
        docker(*COMPOSE, "up", "-d", "--wait", "postgres")
    third = start()
    group(1)
    caught_up(reader)
    verify(events[:301])
    print("PostgreSQL restore seconds", monotonic() - restore, flush=True)
    before = offsets(reader)
    reader.close()
    t = monotonic()
    docker(*COMPOSE, "stop", "kafka")
    try:
        assert finish(third) != 0
        verify(events[:301])
        print("Kafka stop and detection seconds", monotonic() - t, flush=True)
    finally:
        restore = monotonic()
        docker(*COMPOSE, "up", "-d", "--wait", "kafka")
    reader = client(S)
    assert offsets(reader) == before
    send(events[301:])
    last = start()
    group(1)
    caught_up(reader)
    print("Kafka restore seconds", monotonic() - restore, flush=True)
    assert finish(last, True) == 0
    verify(events)
    assert sum(ends(reader)) == 308
    tp = TopicPartition(S.dead_letter_topic, 0, 0)
    assert reader.get_watermark_offsets(tp, timeout=10) == (0, 4)
    reader.assign([tp])
    letters = [
        DeadLetter.model_validate_json(reader.poll(10).value()) for _ in range(4)
    ]
    print(
        "DLQ",
        [
            (letter.code, letter.source_partition, letter.source_offset)
            for letter in letters
        ],
    )
    assert sorted(letter.code for letter in letters) == [
        "CONFLICT",
        "JSON",
        "KEY",
        "MISSING_PAYLOAD",
    ]
    reader.close()


if __name__ == "__main__":
    if not __debug__ or os.getenv("COMPOSE_PROJECT_NAME") != "fsm5lab":
        raise RuntimeError("Run with assertions enabled in fsm5lab only")
    require_lab()
    if sys.argv[1:] == ["boundary"]:
        crash()
    try:
        demo()
    finally:
        for cid in workers:
            docker("stop", "-t", "30", cid)
            docker("rm", cid)
