from datetime import UTC, datetime
from typing import Annotated, Literal
from uuid import UUID

from pydantic import (
    AwareDatetime,
    BaseModel,
    ConfigDict,
    Field,
    StringConstraints,
    field_validator,
)

Identifier = Annotated[
    str, StringConstraints(min_length=1, max_length=64, pattern=r"^[^\s\x00]+$")
]


class TransactionEvent(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True)
    schema_version: int = Field(strict=True, ge=1, le=1)
    transaction_id: UUID
    account_id: Identifier
    event_time: AwareDatetime
    amount_minor: int = Field(strict=True, gt=0, le=2**63 - 1)
    currency: Literal["INR"]
    merchant_id: Identifier
    merchant_category: Literal["electronics", "groceries", "travel", "dining", "other"]
    channel: Literal["online", "pos", "atm"]
    country: str = Field(pattern=r"^[A-Z]{2}$")
    device_id: Identifier

    @field_validator("event_time", mode="before")
    @classmethod
    def timestamp_format(cls, value):
        if not isinstance(value, datetime) and not (
            isinstance(value, str) and "T" in value
        ):
            raise ValueError("Expected ISO timestamp with T and offset")
        return value

    @field_validator("event_time")
    @classmethod
    def normalize(cls, value: datetime) -> datetime:
        return value.astimezone(UTC)
