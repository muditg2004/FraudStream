from collections import Counter, defaultdict
from itertools import islice
from threading import Event
from time import monotonic
from uuid import uuid4

import pytest
from confluent_kafka import Consumer, TopicPartition
from confluent_kafka.admin import AdminClient, NewTopic

from fraudstream.common.config import Settings
from fraudstream.common.events import TransactionEvent
from fraudstream.producer.publisher import kafka_producer, publish
from fraudstream.producer.simulation import Simulation, samples

pytestmark = pytest.mark.integration


def verify_records(servers, topic, expected):
    consumer = Consumer(
        {
            "bootstrap.servers": servers,
            "group.id": str(uuid4()),
            "enable.auto.commit": False,
            "allow.auto.create.topics": False,
        }
    )
    try:
        partitions = [TopicPartition(topic, n, 0) for n in range(3)]
        counts = {
            tp.partition: consumer.get_watermark_offsets(tp, timeout=10)[1]
            for tp in partitions
        }
        assert sum(counts.values()) == len(expected)
        consumer.assign(partitions)
        seen = defaultdict(list)
        accounts = {}
        distribution = Counter()
        deadline = monotonic() + 20
        while distribution.total() < len(expected):
            assert monotonic() < deadline, "Timed out reading Kafka"
            message = consumer.poll(0.5)
            if message is None:
                continue
            assert message.error() is None
            event = TransactionEvent.model_validate_json(message.value())
            assert message.key() == event.account_id.encode()
            assert message.headers() is None
            assert (
                accounts.setdefault(event.account_id, message.partition())
                == message.partition()
            )
            seen[event.account_id].append(event)
            distribution[message.partition()] += 1
        ordered = defaultdict(list)
        for event in expected:
            ordered[event.account_id].append(event)
        assert seen == ordered
        assert distribution == counts and len(distribution) > 1
        return counts
    finally:
        consumer.close()


def test_stream():
    servers = Settings().kafka_bootstrap_servers
    admin = AdminClient({"bootstrap.servers": servers})
    topic = "fs-test-" + uuid4().hex
    admin.create_topics([NewTopic(topic, num_partitions=3, replication_factor=1)])[
        topic
    ].result(timeout=15)
    try:
        config = Simulation(accounts=60, seed=42, start="2026-01-01T00:00:00Z")
        expected = [s.event for s in islice(samples(config), 300)]
        report = publish(
            kafka_producer(servers), topic, config, len(expected), 1000, Event()
        )
        assert report.successful
        assert report.queued == report.acknowledged == len(expected)
        verify_records(servers, topic, expected)
    finally:
        admin.delete_topics([topic])[topic].result(timeout=15)


def test_broker_down():
    producer = kafka_producer("127.0.0.1:1", timeout_ms=1000)
    report = publish(
        producer, "unavailable", Simulation(), 3, 100, Event(), flush_timeout=4
    )
    assert not report.successful and report.elapsed_seconds < 6
    assert report.acknowledged == 0 and report.failed + report.undelivered == 3
