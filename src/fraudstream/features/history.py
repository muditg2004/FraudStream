from datetime import datetime, timedelta
from decimal import Decimal

from pydantic import BaseModel, ConfigDict
from sqlalchemy import func, select
from sqlalchemy.orm import Session

from fraudstream.common.events import TransactionEvent
from fraudstream.database.models import Transaction


class History(BaseModel):
    model_config = ConfigDict(frozen=True)
    prior_count: int
    count_5m: int
    count_1h: int
    amount_1h_minor: int
    mean_minor: Decimal | None
    amount_ratio: Decimal | None
    device_seen: bool | None
    late_event: bool


def history(session: Session, event: TransactionEvent, max_time: datetime) -> History:
    """Call after locking account state, before advancing its high-water mark."""
    t = Transaction
    hour = t.event_time >= event.event_time - timedelta(hours=1)
    query = select(
        func.count(),
        func.count().filter(t.event_time >= event.event_time - timedelta(minutes=5)),
        func.count().filter(hour),
        func.sum(t.amount_minor).filter(hour),
        func.sum(t.amount_minor),
        func.bool_or(t.device_id == event.device_id),
    ).where(
        t.account_id == event.account_id,
        t.event_time < event.event_time,
        t.transaction_id != event.transaction_id,
    )
    count, recent, hour_count, volume, total, seen = session.execute(query).one()
    return History(
        prior_count=count,
        count_5m=recent,
        count_1h=hour_count,
        amount_1h_minor=int(volume or 0),
        mean_minor=Decimal(total) / count if count else None,
        amount_ratio=Decimal(event.amount_minor) * count / total if count else None,
        device_seen=seen,
        late_event=event.event_time < max_time,
    )
