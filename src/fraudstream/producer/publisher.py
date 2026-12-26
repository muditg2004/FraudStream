import logging
from dataclasses import dataclass
from threading import Event
from time import monotonic

from confluent_kafka import KafkaException, Producer

from fraudstream.common.events import TransactionEvent
from fraudstream.producer.simulation import Simulation, samples

logger = logging.getLogger(__name__)


def kafka_producer(servers: str, timeout_ms: int = 10000) -> Producer:
    return Producer(
        {
            "bootstrap.servers": servers,
            "acks": "all",
            "enable.idempotence": True,
            "max.in.flight.requests.per.connection": 5,
            "retries": 10,
            "retry.backoff.ms": 100,
            "delivery.timeout.ms": timeout_ms,
            "linger.ms": 5,
            "queue.buffering.max.messages": 10000,
            "allow.auto.create.topics": False,
        }
    )


@dataclass
class Report:
    generated: int = 0
    queued: int = 0
    acknowledged: int = 0
    failed: int = 0
    undelivered: int = 0
    elapsed_seconds: float = 0

    def delivered(self, error, message):
        if error is None:
            self.acknowledged += 1
        else:
            self.failed += 1

    @property
    def acknowledged_per_second(self) -> float:
        return self.acknowledged / self.elapsed_seconds if self.elapsed_seconds else 0.0

    @property
    def successful(self) -> bool:
        return (
            not (self.failed or self.undelivered)
            and self.generated == self.acknowledged
        )


def enqueue(
    producer: Producer, topic: str, event: TransactionEvent, report: Report, stop: Event
) -> None:
    deadline = monotonic() + 2
    payload = event.model_dump_json().encode()
    while True:
        try:
            producer.produce(
                topic,
                key=event.account_id.encode(),
                value=payload,
                on_delivery=report.delivered,
            )
            report.queued += 1
            return
        except BufferError:
            remaining = deadline - monotonic()
            if remaining <= 0 or stop.is_set():
                raise
            producer.poll(min(remaining, 0.05))


def publish(
    producer: Producer,
    topic: str,
    simulation: Simulation,
    count: int | None,
    tps: float,
    stop: Event,
    flush_timeout: float = 12,
) -> Report:
    report = Report()
    stream = samples(simulation)
    start = monotonic()
    logger.info("publication started", extra={"topic": topic})
    try:
        while count is None or report.generated < count:
            producer.poll(0)
            if stop.is_set() or report.failed:
                break
            delay = start + report.generated / tps - monotonic()
            if delay > 0:
                stop.wait(min(delay, 0.1))
                continue
            event = next(stream).event
            report.generated += 1
            try:
                enqueue(producer, topic, event, report, stop)
            except (BufferError, KafkaException):
                report.failed += 1
                logger.error("enqueue failed", extra={"topic": topic})
                break
    finally:
        remaining = producer.flush(flush_timeout)
        report.undelivered = max(
            remaining, report.generated - report.acknowledged - report.failed
        )
        report.elapsed_seconds = monotonic() - start
    return report
