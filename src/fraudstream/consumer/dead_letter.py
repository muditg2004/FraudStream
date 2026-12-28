from datetime import UTC, datetime
from enum import StrEnum
from hashlib import sha256
from time import monotonic
from uuid import NAMESPACE_URL, UUID, uuid5

from pydantic import (
    AwareDatetime,
    BaseModel,
    ConfigDict,
    Field,
    ValidationError,
    model_validator,
)

from fraudstream.common.events import TransactionEvent
from fraudstream.producer.publisher import kafka_producer


class Reason(StrEnum):
    MISSING_PAYLOAD = "Missing payload"
    UTF8 = "Invalid UTF-8"
    JSON = "Malformed JSON"
    SCHEMA = "Invalid transaction schema"
    MISSING_KEY = "Missing account key"
    KEY = "Account key mismatch"
    CONFLICT = "Conflicting transaction identifier"


class InvalidRecord(ValueError):
    def __init__(self, reason: Reason, transaction_id: UUID | None = None):
        self.reason = reason
        self.transaction_id = transaction_id
        super().__init__(reason.value)


def decode(record) -> TransactionEvent:
    payload = record.value()
    if payload is None:
        raise InvalidRecord(Reason.MISSING_PAYLOAD)
    try:
        event = TransactionEvent.model_validate_json(payload.decode("utf-8"))
    except UnicodeError:
        raise InvalidRecord(Reason.UTF8) from None
    except ValidationError as exc:
        malformed = exc.errors(include_input=False)[0]["type"] == "json_invalid"
        raise InvalidRecord(Reason.JSON if malformed else Reason.SCHEMA) from None
    if record.key() != event.account_id.encode():
        reason = Reason.MISSING_KEY if record.key() is None else Reason.KEY
        raise InvalidRecord(reason, event.transaction_id)
    return event


class DeadLetter(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True)
    schema_version: int = Field(default=1, strict=True, ge=1, le=1)
    rejection_id: UUID
    source_topic: str = Field(min_length=1)
    source_partition: int = Field(strict=True, ge=0)
    source_offset: int = Field(strict=True, ge=0)
    rejected_at: AwareDatetime
    code: str
    description: str
    payload_size: int = Field(strict=True, ge=0)
    payload_sha256: str | None = Field(pattern=r"^[a-f0-9]{64}$")
    transaction_id: UUID | None

    @model_validator(mode="after")
    def check(self):
        if (
            self.code not in Reason.__members__
            or Reason[self.code].value != self.description
        ):
            raise ValueError("Invalid rejection reason")
        if self.rejection_id != identity(
            self.source_topic, self.source_partition, self.source_offset
        ):
            raise ValueError("Invalid rejection ID")
        if (self.payload_sha256 is None) != (self.code == "MISSING_PAYLOAD") or (
            self.payload_sha256 is None and self.payload_size
        ):
            raise ValueError("Invalid payload metadata")
        return self


def identity(topic, partition, offset):
    return uuid5(
        NAMESPACE_URL, f"urn:fraudstream:rejection:{topic}:{partition}:{offset}"
    )


def rejection(record, error: InvalidRecord):
    payload = record.value()
    return DeadLetter(
        rejection_id=identity(record.topic(), record.partition(), record.offset()),
        source_topic=record.topic(),
        source_partition=record.partition(),
        source_offset=record.offset(),
        rejected_at=datetime.now(UTC),
        code=error.reason.name,
        description=error.reason.value,
        payload_size=len(payload or b""),
        payload_sha256=sha256(payload).hexdigest() if payload is not None else None,
        transaction_id=error.transaction_id,
    )


class DeadLetters:
    def __init__(self, settings):
        self.topic = settings.dead_letter_topic
        self.timeout = settings.recovery.dlq_ms / 1000
        self.producer = kafka_producer(
            settings.kafka_bootstrap_servers, settings.recovery.dlq_ms
        )

    def send(self, letter: DeadLetter, stop):
        results = []

        def delivered(error, message):
            results.append(error)

        deadline = monotonic() + self.timeout
        while not stop.is_set() and monotonic() < deadline:
            try:
                self.producer.produce(
                    self.topic,
                    key=str(letter.rejection_id).encode(),
                    value=letter.model_dump_json().encode(),
                    on_delivery=delivered,
                )
                break
            except BufferError:
                self.producer.poll(0.05)
        else:
            raise RuntimeError("DLQ enqueue unresolved")
        # Drain only this in-flight record, even during shutdown.
        while not results and monotonic() < deadline:
            self.producer.poll(0.05)
        if len(results) != 1 or results[0] is not None:
            raise RuntimeError("DLQ delivery unconfirmed")
