from datetime import datetime
from typing import Annotated
from uuid import UUID

from sqlalchemy import (
    BigInteger,
    CheckConstraint,
    DateTime,
    ForeignKey,
    Index,
    String,
    false,
    func,
)
from sqlalchemy.dialects.postgresql import JSONB
from sqlalchemy.orm import DeclarativeBase, Mapped, mapped_column

Created = Annotated[datetime, mapped_column(server_default=func.now())]
Identifier = Annotated[str, mapped_column(String(64))]


class Base(DeclarativeBase):
    type_annotation_map = {datetime: DateTime(timezone=True)}


class Transaction(Base):
    __tablename__ = "transactions"
    transaction_id: Mapped[UUID] = mapped_column(primary_key=True)
    schema_version: Mapped[int]
    account_id: Mapped[Identifier]
    event_time: Mapped[datetime]
    amount_minor: Mapped[int] = mapped_column(BigInteger)
    currency: Mapped[str] = mapped_column(String(3))
    merchant_id: Mapped[Identifier]
    merchant_category: Mapped[str] = mapped_column(String(32))
    channel: Mapped[str] = mapped_column(String(16))
    country: Mapped[str] = mapped_column(String(2))
    device_id: Mapped[Identifier]
    processed_at: Mapped[Created]
    late_event: Mapped[bool] = mapped_column(server_default=false())
    __table_args__ = (
        CheckConstraint("amount_minor > 0", name="positive_amount"),
        Index("ix_transactions_account_time", "account_id", "event_time"),
        Index("ix_transactions_processed", "processed_at"),
    )


class AccountState(Base):
    __tablename__ = "account_state"
    account_id: Mapped[Identifier] = mapped_column(primary_key=True)
    max_event_time: Mapped[datetime]
    updated_at: Mapped[Created] = mapped_column(onupdate=func.now())


class RiskAssessment(Base):
    __tablename__ = "risk_assessments"
    transaction_id: Mapped[UUID] = mapped_column(
        ForeignKey("transactions.transaction_id"), primary_key=True
    )
    ml_probability: Mapped[float]
    rule_score: Mapped[float]
    final_risk_score: Mapped[float]
    risk_level: Mapped[str] = mapped_column(String(6))
    model_version: Mapped[Identifier]
    scoring_policy_version: Mapped[Identifier]
    feature_snapshot: Mapped[dict] = mapped_column(JSONB)
    rule_reasons: Mapped[list] = mapped_column(JSONB)
    created_at: Mapped[Created]
    __table_args__ = (
        CheckConstraint(
            "risk_level IN ('LOW','MEDIUM','HIGH')", name="assessment_level"
        ),
        *(
            CheckConstraint(f"{field} BETWEEN 0 AND 1", name=f"valid_{field}")
            for field in ("ml_probability", "rule_score", "final_risk_score")
        ),
    )


class FraudAlert(Base):
    __tablename__ = "fraud_alerts"
    alert_id: Mapped[UUID] = mapped_column(primary_key=True)
    transaction_id: Mapped[UUID] = mapped_column(
        ForeignKey("risk_assessments.transaction_id"), unique=True
    )
    risk_level: Mapped[str] = mapped_column(String(6))
    reasons: Mapped[list] = mapped_column(JSONB)
    created_at: Mapped[Created]
    __table_args__ = (
        CheckConstraint("risk_level IN ('LOW','MEDIUM','HIGH')", name="alert_level"),
        Index("ix_alerts_level_created", "risk_level", "created_at"),
    )
