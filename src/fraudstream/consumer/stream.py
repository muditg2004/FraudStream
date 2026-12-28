import logging
from dataclasses import dataclass
from threading import Event

from confluent_kafka import Consumer, KafkaException, TopicPartition
from pydantic import ValidationError

from fraudstream.common.config import Settings
from fraudstream.common.events import TransactionEvent
from fraudstream.consumer.service import Conflict, Processor

logger = logging.getLogger(__name__)


@dataclass
class Counters:
    received: int = 0
    processed: int = 0
    duplicates: int = 0
    invalid: int = 0
    alerts: int = 0
    processing_failures: int = 0
    committed_offsets: int = 0
    commit_failures: int = 0


class InvalidRecord(ValueError):
    pass


def decode(record) -> TransactionEvent:
    payload = record.value()
    if payload is None:
        raise InvalidRecord("Missing payload")
    try:
        event = TransactionEvent.model_validate_json(payload.decode("utf-8"))
    except (UnicodeError, ValidationError):
        raise InvalidRecord("Invalid transaction") from None
    if record.key() != event.account_id.encode("utf-8"):
        raise InvalidRecord("Account key mismatch")
    return event


def client(settings: Settings) -> Consumer:
    return Consumer(
        {
            "bootstrap.servers": settings.kafka_bootstrap_servers,
            "group.id": settings.consumer_group_id,
            "enable.auto.commit": False,
            "enable.auto.offset.store": False,
            "auto.offset.reset": "earliest",
            "allow.auto.create.topics": False,
        }
    )


def handle(consumer: Consumer, record, processor: Processor, stats: Counters):
    stats.received += 1
    context = dict(
        topic=record.topic(), partition=record.partition(), offset=record.offset()
    )
    try:
        level = processor.process(decode(record))
    except (InvalidRecord, Conflict):
        stats.invalid += 1
        logger.error("record rejected", extra=context)
        raise
    except Exception:
        stats.processing_failures += 1
        logger.error("transaction failed", extra=context)
        raise
    if level is None:
        stats.duplicates += 1
    else:
        stats.processed += 1
        stats.alerts += int(level in ("MEDIUM", "HIGH"))
    position = TopicPartition(record.topic(), record.partition(), record.offset() + 1)
    try:
        committed = consumer.commit(offsets=[position], asynchronous=False)
        if (
            len(committed) != 1
            or committed[0].error is not None
            or committed[0].topic != record.topic()
            or committed[0].partition != record.partition()
            or committed[0].offset != record.offset() + 1
        ):
            raise RuntimeError("Offset commit failed")
    except Exception:
        stats.commit_failures += 1
        logger.error("offset not confirmed", extra=context)
        raise
    stats.committed_offsets += 1
    logger.debug(
        "record committed", extra={**context, "risk_level": level or "duplicate"}
    )


def consume(
    consumer: Consumer,
    topic: str,
    processor: Processor,
    stats: Counters,
    stop: Event,
    count: int | None = None,
):
    try:
        consumer.subscribe([topic])
        while not stop.is_set() and (count is None or stats.received < count):
            record = consumer.poll(0.5)
            if record is None:
                continue
            if record.error():
                raise KafkaException(record.error())
            handle(consumer, record, processor, stats)
    finally:
        consumer.close()
