"""M7 reconciliation against a fresh, running fsm7lab stack. No service interruptions."""

import json
from collections import Counter
from hashlib import sha256
from itertools import islice
from pathlib import Path
from time import monotonic
from urllib.request import urlopen

import reliability_demo as lab
from confluent_kafka import TopicPartition

from fraudstream.consumer.dead_letter import DeadLetter
from fraudstream.ml.hybrid_evaluation import (
    DIGEST,
    MODEL,
    RULES,
    THRESHOLD,
    check_lab,
    check_volume,
    docker,
    save,
)
from fraudstream.producer.publisher import kafka_producer
from fraudstream.producer.simulation import Simulation, samples


def api(path):
    with urlopen("http://127.0.0.1:8000/" + path, timeout=10) as r:
        return json.load(r)


def validate(reader):
    settings = lab.S
    check_lab(settings)
    check_volume("kafka", "fsm7lab_kdata", "/var/lib/kafka/data")
    compose = ["compose", "-p", "fsm7lab"]
    if (
        settings.kafka_bootstrap_servers != "127.0.0.1:9092"
        or docker(*compose, "port", "kafka", "9092") != "127.0.0.1:9092"
        or docker(*compose, "port", "api", "8000") != "127.0.0.1:8000"
        or len(docker(*compose, "ps", "-q", "consumer").splitlines()) != 2
    ):
        raise RuntimeError("Dedicated fsm7lab required")
    tp = TopicPartition(settings.dead_letter_topic, 0, 0)
    if (
        lab.counts() != (0, 0, 0, 0)
        or any(lab.ends(reader))
        or reader.get_watermark_offsets(tp, timeout=10) != (0, 0)
        or api("api/v1/stats")["total_transactions"]
    ):
        raise RuntimeError("Expected empty lab")
    lab.group(2)
    config = Simulation(
        seed=74,
        accounts=50,
        anomaly_rate=0.02,
        simulation_id="m7-stream",
        start="2027-01-04T00:00:00Z",
    )
    events = [s.event for s in islice(samples(config), 500)]
    records = []

    def add(tx, kind, **changes):
        body = tx.model_dump(mode="json") | changes
        records.append((body["account_id"].encode(), json.dumps(body).encode(), kind))

    for tx in events[:-1]:
        add(tx, "new")
    for tx in events[:5]:
        add(tx, "replay")
    add(events[5], "CONFLICT", amount_minor=events[5].amount_minor + 1)
    for field in ("account_id", "merchant_id", "device_id"):
        add(events[6], "SCHEMA", **{field: "bad\x00value"})
    add(events[7], "SCHEMA", schema_version=2)
    add(events[8], "SCHEMA", amount_minor="300")
    add(events[-1], "new")
    out = Path("artifacts/m7-stream")
    out.mkdir(exist_ok=False)
    save(
        out / "manifest.json",
        dict(
            simulation=config.model_dump(mode="json"),
            source=len(records),
            ids=[str(tx.transaction_id) for tx in events],
            kinds=[k for _, _, k in records],
        ),
    )
    producer = kafka_producer(settings.kafka_bootstrap_servers)
    delivered = {}

    def callback(index):
        def ack(error, message):
            if error is not None or index in delivered:
                raise RuntimeError("Failed or duplicate delivery callback")
            delivered[index] = (message.partition(), message.offset())

        return ack

    start = monotonic()
    for i, (key, payload, _) in enumerate(records):
        producer.produce(lab.TOPIC, key=key, value=payload, on_delivery=callback(i))
    pending = producer.flush(25)
    producer_seconds = monotonic() - start
    assert not pending and len(delivered) == len(set(delivered.values())) == len(
        records
    )
    ends = lab.ends(reader)
    assert sum(ends) == len(records)
    assert set(delivered.values()) == {
        (p, i) for p, end in enumerate(ends) for i in range(end)
    }
    save(out / "delivery.json", delivered)
    lab.caught_up(reader)
    caught = monotonic() - start
    lab.verify(events)
    assert lab.offsets(reader) == ends
    reject = {
        (p, o): (records[i][2], sha256(records[i][1]).hexdigest())
        for i, (p, o) in delivered.items()
        if records[i][2] in ("SCHEMA", "CONFLICT")
    }
    assert reader.get_watermark_offsets(tp, timeout=10) == (0, len(reject))
    reader.assign([tp])
    for _ in range(len(reject)):
        msg = reader.poll(10)
        letter = DeadLetter.model_validate_json(msg.value())
        assert letter.source_topic == lab.TOPIC
        assert msg.key() == str(letter.rejection_id).encode()
        assert reject.pop((letter.source_partition, letter.source_offset)) == (
            letter.code,
            letter.payload_sha256,
        )
    assert not reject
    stats = api("api/v1/stats")
    assert lab.counts() == tuple(
        stats[k]
        for k in (
            "total_transactions",
            "total_assessments",
            "total_alerts",
            "total_accounts",
        )
    )
    with lab.engine.connect() as db:
        rows = db.exec_driver_sql(
            """SELECT t.transaction_id,t.late_event,r.risk_level,r.feature_snapshot,r.rule_reasons,r.model_version,r.scoring_policy_version,a.alert_id,a.reasons,t.processed_at FROM transactions t JOIN risk_assessments r USING(transaction_id) LEFT JOIN fraud_alerts a USING(transaction_id)"""
        ).all()
    levels = Counter(r.risk_level for r in rows)
    assert stats["risk_distribution"] == levels
    assert stats["late_transactions"] == sum(r.late_event for r in rows)
    assert stats["alert_rate"] == stats["total_alerts"] / len(events)
    from datetime import datetime

    assert datetime.fromisoformat(stats["latest_processed_at"]) == max(
        r.processed_at for r in rows
    )
    for row in rows:
        snap = row.feature_snapshot
        assert row.model_version == MODEL and row.scoring_policy_version == "hybrid-v1"
        assert (
            snap["artifact_sha256"] == DIGEST
            and snap["ml_threshold"] == THRESHOLD
            and snap["rules"] == RULES.model_dump()
        )
        assert (row.alert_id is None) == (row.risk_level == "LOW")
        if row.alert_id:
            assert row.reasons == row.rule_reasons
    examples = []
    for level in sorted(levels):
        row = next(r for r in rows if r.risk_level == level)
        body = api("api/v1/transactions/" + str(row.transaction_id))
        assert (
            body["feature_snapshot"] == row.feature_snapshot
            and body["rule_reasons"] == row.rule_reasons
        )
        if row.alert_id:
            assert api("api/v1/alerts/" + str(row.alert_id)) == body
        examples.append(body)
    elapsed = monotonic() - start
    result = dict(
        stats=stats,
        counts=Counter(k for _, _, k in records),
        offsets=ends,
        acknowledged=len(delivered),
        producer_seconds=producer_seconds,
        catch_up_seconds=caught,
        total_seconds=elapsed,
        ack_per_second=len(records) / producer_seconds,
        source_per_second=len(records) / caught,
    )
    save(out / "examples.json", examples)
    save(out / "results.json", result)
    print(result)


if __name__ == "__main__":
    if not __debug__:
        raise RuntimeError("Enable assertions")
    reader = lab.client(lab.S)
    try:
        validate(reader)
    finally:
        reader.close()
        lab.engine.dispose()
