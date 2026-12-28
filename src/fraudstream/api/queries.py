from fastapi import HTTPException
from sqlalchemy import func, select, true, tuple_

from fraudstream.api import pagination
from fraudstream.api.schemas import Alerts, Transactions
from fraudstream.database.models import AccountState
from fraudstream.database.models import FraudAlert as A
from fraudstream.database.models import RiskAssessment as R
from fraudstream.database.models import Transaction as T

scores = (R.ml_probability, R.rule_score, R.final_risk_score)
summary = (
    *T.__table__.columns,
    *scores,
    R.risk_level,
    R.model_version,
    R.scoring_policy_version,
    A.alert_id,
)
alert_columns = (
    *A.__table__.columns,
    T.account_id,
    T.event_time,
    T.amount_minor,
    T.currency,
    *scores,
)


def listing(db, filters: Transactions | Alerts):
    if isinstance(filters, Transactions):
        query = select(*summary).select_from(T).join(R).outerjoin(A)
        sort, key = T.processed_at, T.transaction_id
        date, start, end = T.event_time, filters.event_from, filters.event_to
        fields = (
            T.account_id,
            R.risk_level,
            T.channel,
            T.merchant_category,
            T.late_event,
        )
    else:
        query = select(*alert_columns).select_from(A).join(R).join(T)
        sort, key = A.created_at, A.alert_id
        date, start, end = A.created_at, filters.created_from, filters.created_to
        fields = (T.account_id, A.risk_level)
    for field in fields:
        value = getattr(filters, field.key)
        if value is not None:
            query = query.where(field == value)
    if start:
        query = query.where(date >= start)
    if end:
        query = query.where(date < end)
    if filters.cursor:
        query = query.where(tuple_(sort, key) < pagination.decode(filters))
    rows = (
        db.execute(query.order_by(sort.desc(), key.desc()).limit(filters.limit + 1))
        .mappings()
        .all()
    )
    more = len(rows) > filters.limit
    token = None
    if more:
        last = rows[filters.limit - 1]
        token = pagination.encode(filters, last[sort.key], last[key.key])
    return dict(
        items=rows[: filters.limit],
        limit=filters.limit,
        has_more=more,
        next_cursor=token,
    )


def detail(db, identifier, *, alert=False):
    query = (
        select(
            *summary,
            R.feature_snapshot,
            R.rule_reasons,
            R.created_at.label("assessment_created_at"),
            A.created_at.label("alert_time"),
            A.reasons,
            A.risk_level.label("alert_level"),
        )
        .select_from(T)
        .outerjoin(R)
        .outerjoin(A)
    )
    field = A.alert_id if alert else T.transaction_id
    row = db.execute(query.where(field == identifier)).mappings().one_or_none()
    if row is None:
        raise HTTPException(404, "resource not found")
    result = dict(row)
    level = result.pop("alert_level")
    reasons = result.pop("reasons")
    created = result.pop("alert_time")
    if (
        not result["risk_level"]
        or (result["risk_level"] != "LOW") != (level is not None)
        or (
            level
            and (level != result["risk_level"] or reasons != result["rule_reasons"])
        )
    ):
        raise InconsistentDecision
    result["alert"] = (
        dict(
            alert_id=result["alert_id"],
            transaction_id=result["transaction_id"],
            risk_level=level,
            reasons=reasons,
            created_at=created,
        )
        if level
        else None
    )
    return result


class InconsistentDecision(Exception):
    pass


def statistics(db):
    counts = (
        select(
            func.count().label("total_assessments"),
            *(
                func.count().filter(R.risk_level == level).label(level)
                for level in ("LOW", "MEDIUM", "HIGH")
            ),
        )
        .select_from(R)
        .cte()
    )
    tx = (
        select(
            func.count().label("total_transactions"),
            func.count().filter(T.late_event).label("late_transactions"),
            func.max(T.processed_at).label("latest_processed_at"),
        )
        .select_from(T)
        .cte()
    )
    query = select(
        tx,
        counts,
        select(func.count()).select_from(A).scalar_subquery().label("total_alerts"),
        select(func.count())
        .select_from(AccountState)
        .scalar_subquery()
        .label("total_accounts"),
        func.statement_timestamp().label("generated_at"),
    ).select_from(tx.join(counts, true()))
    result = dict(db.execute(query).mappings().one())
    result["risk_distribution"] = {k: result.pop(k) for k in ("LOW", "MEDIUM", "HIGH")}
    result["alert_rate"] = (
        result["total_alerts"] / result["total_transactions"]
        if result["total_transactions"]
        else 0.0
    )
    return result
