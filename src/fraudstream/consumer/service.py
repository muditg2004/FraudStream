from uuid import uuid4

from pydantic import Field, StrictBool
from sqlalchemy import func, insert, select
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.orm import Session, sessionmaker

from fraudstream.common.config import Rules
from fraudstream.common.events import TransactionEvent
from fraudstream.database.models import (
    AccountState,
    FraudAlert,
    RiskAssessment,
    Transaction,
)
from fraudstream.detection.inference import Predictor
from fraudstream.detection.policy import POLICY_VERSION, decide
from fraudstream.features.history import History, history


class Conflict(ValueError):
    """A transaction ID already belongs to a different event."""


class Snapshot(History):
    ml_threshold: float = Field(strict=True, ge=0, le=1)
    ml_positive: StrictBool
    rules: Rules
    artifact_sha256: str = Field(pattern=r"^[0-9a-f]{64}$")


def confirm_duplicate(db: Session, event: TransactionEvent) -> None:
    """Check durable effects without re-running inference or reading new history."""
    key = event.transaction_id
    existing = db.get(Transaction, key)
    if existing is None:
        raise RuntimeError("Missing stored transaction after ID collision")
    if any(getattr(existing, k) != v for k, v in event.model_dump().items()):
        raise Conflict("Transaction payload conflict")
    state = db.get(AccountState, event.account_id)
    assessment = db.get(RiskAssessment, key)
    alert = db.scalar(select(FraudAlert).where(FraudAlert.transaction_id == key))
    if state is None or state.max_event_time < event.event_time or assessment is None:
        raise RuntimeError("Incomplete stored transaction")
    snapshot = Snapshot.model_validate(assessment.feature_snapshot)
    if (
        not assessment.model_version
        or not assessment.scoring_policy_version
        or snapshot.late_event != existing.late_event
        or snapshot.ml_positive != (assessment.ml_probability >= snapshot.ml_threshold)
        or not isinstance(assessment.rule_reasons, list)
        or (alert is None) != (assessment.risk_level == "LOW")
        or (
            alert is not None
            and (
                alert.risk_level != assessment.risk_level
                or alert.reasons != assessment.rule_reasons
            )
        )
    ):
        raise RuntimeError("Incomplete assessment or inconsistent alert")


class Processor:
    def __init__(self, sessions: sessionmaker, predictor: Predictor, rules: Rules):
        self.sessions = sessions
        self.predictor = predictor
        self.rules = rules

    def process(self, event: TransactionEvent) -> str | None:
        """Return the committed level, or None for a confirmed duplicate."""
        key = event.transaction_id
        values = event.model_dump()
        with self.sessions.begin() as db:
            reservation = (
                pg_insert(Transaction)
                .values(**values)
                .on_conflict_do_nothing(index_elements=[Transaction.transaction_id])
                .returning(Transaction.transaction_id)
            )
            if db.scalar(reservation) is None:
                confirm_duplicate(db, event)
                return None

            db.execute(
                pg_insert(AccountState)
                .values(account_id=event.account_id, max_event_time=event.event_time)
                .on_conflict_do_nothing()
            )
            state = db.scalars(
                select(AccountState)
                .where(AccountState.account_id == event.account_id)
                .with_for_update()
            ).one()
            features = history(db, event, state.max_event_time)
            probability = self.predictor.predict(event)
            decision = decide(
                features, probability, self.predictor.threshold, self.rules
            )
            snapshot = Snapshot(
                **features.model_dump(),
                ml_threshold=self.predictor.threshold,
                artifact_sha256=self.predictor.artifact_sha256,
                ml_positive=decision.ml_positive,
                rules=self.rules,
            ).model_dump(mode="json")
            if features.late_event:
                db.get(Transaction, key).late_event = True
            db.execute(
                insert(RiskAssessment).values(
                    transaction_id=key,
                    ml_probability=probability,
                    rule_score=decision.rule_score,
                    final_risk_score=decision.final_score,
                    risk_level=decision.level,
                    model_version=self.predictor.model_version,
                    scoring_policy_version=POLICY_VERSION,
                    feature_snapshot=snapshot,
                    rule_reasons=decision.reasons,
                )
            )
            if decision.level != "LOW":
                db.execute(
                    insert(FraudAlert).values(
                        alert_id=uuid4(),
                        transaction_id=key,
                        risk_level=decision.level,
                        reasons=decision.reasons,
                    )
                )
            state.max_event_time = max(state.max_event_time, event.event_time)
            state.updated_at = func.clock_timestamp()
        return decision.level
