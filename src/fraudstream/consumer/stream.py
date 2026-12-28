import logging
from threading import Event
from time import monotonic

from confluent_kafka import Consumer, KafkaError, KafkaException, TopicPartition

from fraudstream.common.config import Recovery, Settings
from fraudstream.consumer.dead_letter import InvalidRecord, Reason, decode, rejection
from fraudstream.consumer.recovery import Counters, process_with_retry
from fraudstream.consumer.service import Conflict, Processor

logger = logging.getLogger(__name__)


class Ownership:
    def __init__(self, stats):
        self.stats = stats
        self.active = set()
        self.failure = None
        self.disconnected = None

    def change(self, partitions, kind):
        keys = {(p.topic, p.partition) for p in partitions}
        if kind == "assigned":
            self.active.update(keys)
            self.stats.assignments += 1
            self.disconnected = None
        else:
            self.active.difference_update(keys)
            if kind == "lost":
                self.stats.losses += 1
                self.failure = RuntimeError("Partition ownership lost")
            else:
                self.stats.revocations += 1
        logger.info(
            kind, extra={"partitions": ",".join(f"{t}:{p}" for t, p in sorted(keys))}
        )

    def error(self, error):
        self.stats.poll_errors += 1
        logger.warning("broker error", extra={"kafka_code": error.code()})
        if error.fatal() or error.code() in (
            KafkaError._MAX_POLL_EXCEEDED,
            KafkaError._ASSIGNMENT_LOST,
        ):
            self.failure = KafkaException(error)
        elif (
            error.code()
            in (
                KafkaError._TRANSPORT,
                KafkaError._ALL_BROKERS_DOWN,
                KafkaError._TIMED_OUT,
            )
            or error.retriable()
        ):
            if self.disconnected is None:
                self.disconnected = monotonic()
        else:
            self.failure = KafkaException(error)

    def check(self, record=None):
        if self.failure:
            raise self.failure
        if self.disconnected is not None and monotonic() - self.disconnected >= 5:
            raise RuntimeError("Broker recovery deadline exceeded")
        if (
            record is not None
            and (record.topic(), record.partition()) not in self.active
        ):
            raise RuntimeError("Partition no longer assigned")


def client(settings: Settings, ownership=None) -> Consumer:
    config = {
        "bootstrap.servers": settings.kafka_bootstrap_servers,
        "group.id": settings.consumer_group_id,
        "enable.auto.commit": False,
        "enable.auto.offset.store": False,
        "auto.offset.reset": "earliest",
        "allow.auto.create.topics": False,
        "max.poll.interval.ms": 300000,
        "session.timeout.ms": 10000,
        "heartbeat.interval.ms": 3000,
        "socket.timeout.ms": 10000,
    }
    if ownership is not None:
        config["error_cb"] = ownership.error
    return Consumer(config)


def handle(
    consumer: Consumer,
    record,
    processor: Processor,
    stats: Counters,
    *,
    dlq=None,
    limits=None,
    stop=None,
    ownership=None,
):
    stop = stop or Event()
    stats.received += 1
    context = dict(
        topic=record.topic(), partition=record.partition(), offset=record.offset()
    )
    try:
        event = decode(record)
        try:
            level = process_with_retry(
                processor, event, limits or Recovery(), stats, stop, context
            )
        except Conflict:
            raise InvalidRecord(Reason.CONFLICT, event.transaction_id) from None
    except InvalidRecord as error:
        stats.invalid += 1
        logger.warning(
            "record rejected", extra={**context, "reason": error.reason.name}
        )
        if dlq is None:
            raise
        try:
            dlq.send(rejection(record, error), stop)
        except Exception:
            stats.dlq_failures += 1
            logger.error("dead letter unconfirmed", extra=context)
            raise
        stats.dead_lettered += 1
        level = "DLQ"
    except Exception:
        stats.processing_failures += 1
        if not stats.exhausted and not stop.is_set():
            stats.internal_failures += 1
        logger.error("transaction failed", extra=context)
        raise
    else:
        if level is None:
            stats.duplicates += 1
        else:
            stats.processed += 1
            stats.alerts += int(level in ("MEDIUM", "HIGH"))
    position = TopicPartition(record.topic(), record.partition(), record.offset() + 1)
    try:
        if ownership is not None:
            ownership.check(record)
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
    *,
    limits=None,
    dlq=None,
    ownership=None,
):
    owner = ownership or Ownership(stats)
    try:
        consumer.subscribe(
            [topic],
            on_assign=lambda c, p: owner.change(p, "assigned"),
            on_revoke=lambda c, p: owner.change(p, "revoked"),
            on_lost=lambda c, p: owner.change(p, "lost"),
        )
        while not stop.is_set() and (count is None or stats.received < count):
            try:
                record = consumer.poll(0.5)
            except KafkaException as error:
                if not error.args or not isinstance(error.args[0], KafkaError):
                    raise
                owner.error(error.args[0])
                owner.check()
                stop.wait(0.1)
                continue
            owner.check()
            if stop.is_set() or record is None:
                continue
            if record.error():
                owner.error(record.error())
                owner.check()
                stop.wait(0.1)
                continue
            owner.check(record)
            owner.disconnected = None
            handle(
                consumer,
                record,
                processor,
                stats,
                stop=stop,
                limits=limits,
                dlq=dlq,
                ownership=owner,
            )
    finally:
        consumer.close()
