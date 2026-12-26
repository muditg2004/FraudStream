from collections.abc import Iterator
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from random import Random
from uuid import NAMESPACE_URL, uuid4, uuid5

from pydantic import AwareDatetime, BaseModel, ConfigDict, Field, field_validator

from fraudstream.common.events import TransactionEvent

CATEGORIES = ("electronics", "groceries", "travel", "dining", "other")
CHANNELS = ("online", "pos", "atm")


class Simulation(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True, allow_inf_nan=False)
    accounts: int = Field(default=100, ge=1, le=1_000_000, strict=True)
    seed: int = Field(default_factory=lambda: uuid4().int, ge=0, strict=True)
    simulation_id: str = Field(
        default_factory=lambda: str(uuid4()), pattern=r"^\S{1,128}$"
    )
    start: AwareDatetime | None = None
    anomaly_rate: float = Field(default=0.05, ge=0, le=1, strict=True)

    @field_validator("start", mode="before")
    @classmethod
    def iso_time(cls, value):
        if value is None:
            return None
        if not isinstance(value, datetime) and not (
            isinstance(value, str) and "T" in value
        ):
            raise ValueError("Use ISO 8601 with a timezone")
        return value

    @field_validator("start")
    @classmethod
    def utc(cls, value: datetime | None) -> datetime | None:
        return value.astimezone(UTC) if value is not None else None


@dataclass(frozen=True, slots=True)
class Profile:
    identity: str
    typical_paise: int
    channel: str
    category: str


@dataclass(frozen=True, slots=True)
class Sample:
    event: TransactionEvent
    anomalous: bool


def samples(config: Simulation) -> Iterator[Sample]:
    rng = Random(config.seed)
    namespace = uuid5(NAMESPACE_URL, "urn:fraudstream:" + config.simulation_id)
    profiles: dict[int, Profile] = {}
    sequence = 0
    while True:
        account = rng.randrange(config.accounts)
        if account not in profiles:
            profiles[account] = Profile(
                uuid5(namespace, f"account:{account}").hex,
                rng.randint(10000, 250000),
                rng.choice(CHANNELS),
                rng.choice(CATEGORIES),
            )
        profile = profiles[account]
        anomalous = rng.random() < config.anomaly_rate
        novelty = 0.65 if anomalous else 0.2
        channel = rng.choice(CHANNELS) if rng.random() < novelty else profile.channel
        category = (
            rng.choice(CATEGORIES) if rng.random() < novelty else profile.category
        )
        device = 1 if rng.random() < novelty / 2 else 0
        amount = round(
            profile.typical_paise * rng.lognormvariate(0.85 if anomalous else 0, 0.75)
        )
        event = TransactionEvent(
            schema_version=1,
            transaction_id=uuid5(namespace, str(sequence)),
            account_id=f"ACC-{profile.identity}",
            event_time=datetime.now(UTC)
            if config.start is None
            else config.start + timedelta(milliseconds=100 * sequence),
            amount_minor=max(1, min(amount, 5_000_000)),
            currency="INR",
            merchant_id=f"MER-{category[:3].upper()}-{rng.randrange(100):03d}",
            merchant_category=category,
            channel=channel,
            country="IN",
            device_id=f"DEV-{profile.identity}-{device}",
        )
        yield Sample(event, anomalous)
        sequence += 1
