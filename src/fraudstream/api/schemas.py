from datetime import UTC, datetime
from typing import Annotated, Generic, Literal, TypeVar
from uuid import UUID

from pydantic import (
    AfterValidator,
    AwareDatetime,
    BaseModel,
    BeforeValidator,
    ConfigDict,
    Field,
    field_validator,
    model_validator,
)

from fraudstream.common.events import Identifier, TransactionEvent

Risk = Literal["LOW", "MEDIUM", "HIGH"]
AlertRisk = Literal["MEDIUM", "HIGH"]
Score = Annotated[float, Field(ge=0, le=1)]


def utc(value: datetime):
    try:
        return value.astimezone(UTC)
    except OverflowError:
        raise ValueError("Invalid UTC instant") from None


def iso(value):
    if not isinstance(value, str) or "T" not in value:
        raise ValueError("Expected an ISO timestamp")
    return value


Instant = Annotated[AwareDatetime, AfterValidator(utc)]
Bound = Annotated[Instant, BeforeValidator(iso)]


class Filters(BaseModel):
    model_config = ConfigDict(extra="forbid")
    account_id: Identifier | None = None
    limit: int = Field(default=50, ge=1, le=100)
    cursor: str | None = Field(default=None, min_length=1, max_length=512)

    @field_validator("limit", mode="before")
    @classmethod
    def integer_limit(cls, value):
        if type(value) is int or (
            isinstance(value, str) and value.isascii() and value.isdecimal()
        ):
            return value
        raise ValueError("Expected integer limit")

    @field_validator("account_id")
    @classmethod
    def postgres_text(cls, value):
        if value and "\x00" in value:
            raise ValueError("Invalid account ID")
        return value

    def check_range(self, start, end):
        if start and end and start >= end:
            raise ValueError("Invalid time interval")
        return self


class Transactions(Filters):
    risk_level: Risk | None = None
    channel: Literal["online", "pos", "atm"] | None = None
    merchant_category: (
        Literal["electronics", "groceries", "travel", "dining", "other"] | None
    ) = None
    event_from: Bound | None = None
    event_to: Bound | None = None
    late_event: bool | None = None

    @model_validator(mode="after")
    def interval(self):
        return self.check_range(self.event_from, self.event_to)


class Alerts(Filters):
    risk_level: AlertRisk | None = None
    created_from: Bound | None = None
    created_to: Bound | None = None

    @model_validator(mode="after")
    def interval(self):
        return self.check_range(self.created_from, self.created_to)


class Scores(BaseModel):
    ml_probability: Score = Field(description="Uncalibrated model estimate")
    rule_score: Score = Field(description="Ordinal behavioral evidence")
    final_risk_score: Score = Field(description="Ordinal hybrid policy score")


class TransactionItem(TransactionEvent, Scores):
    processed_at: Instant
    late_event: bool
    risk_level: Risk
    model_version: str = Field(min_length=1, examples=["m3-3b6643912702b142"])
    scoring_policy_version: str = Field(min_length=1, examples=["hybrid-v1"])
    alert_id: UUID | None


class Evidence(BaseModel):
    model_config = ConfigDict(extra="allow", strict=True)
    prior_count: int
    count_5m: int
    count_1h: int
    amount_1h_minor: int
    mean_minor: str | None
    amount_ratio: str | None
    device_seen: bool | None
    late_event: bool
    ml_threshold: Score
    ml_positive: bool
    rules: dict[str, int | float]
    artifact_sha256: str = Field(pattern="^[0-9a-f]{64}$")


class Reason(BaseModel):
    """Original JSON fields depend on the stored reason code."""

    model_config = ConfigDict(extra="allow")
    code: str = Field(examples=["VELOCITY", "ML_THRESHOLD_MET"])


class Alert(BaseModel):
    alert_id: UUID
    transaction_id: UUID
    risk_level: AlertRisk
    created_at: Instant
    reasons: list[Reason]


class AlertItem(Alert, Scores):
    account_id: Identifier
    event_time: Instant
    amount_minor: int = Field(strict=True, gt=0)
    currency: Literal["INR"]


class Decision(TransactionItem):
    assessment_created_at: Instant
    feature_snapshot: Evidence
    rule_reasons: list[Reason]
    alert: Alert | None


Item = TypeVar("Item")


class Page(BaseModel, Generic[Item]):
    items: list[Item]
    limit: int
    has_more: bool
    next_cursor: str | None


class Distribution(BaseModel):
    LOW: int
    MEDIUM: int
    HIGH: int


class Statistics(BaseModel):
    total_transactions: int
    total_assessments: int
    total_alerts: int
    total_accounts: int
    late_transactions: int
    risk_distribution: Distribution
    alert_rate: Score
    latest_processed_at: Instant | None
    generated_at: Instant
    model_config = ConfigDict(
        json_schema_extra={
            "examples": [
                dict(
                    total_transactions=10,
                    total_assessments=10,
                    total_alerts=3,
                    total_accounts=4,
                    late_transactions=1,
                    risk_distribution=dict(LOW=7, MEDIUM=2, HIGH=1),
                    alert_rate=0.3,
                    latest_processed_at="2026-12-01T00:00:01Z",
                    generated_at="2026-12-01T00:00:05Z",
                )
            ]
        }
    )
