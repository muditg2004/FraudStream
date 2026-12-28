import logging
from dataclasses import dataclass
from time import monotonic

import psycopg
from sqlalchemy.exc import DBAPIError, TimeoutError

logger = logging.getLogger(__name__)


@dataclass
class Counters:
    received: int = 0
    processed: int = 0
    duplicates: int = 0
    invalid: int = 0
    alerts: int = 0
    internal_failures: int = 0
    processing_failures: int = 0
    committed_offsets: int = 0
    commit_failures: int = 0
    dead_lettered: int = 0
    dlq_failures: int = 0
    retries: int = 0
    exhausted: int = 0
    transient_failures: int = 0
    assignments: int = 0
    revocations: int = 0
    losses: int = 0
    poll_errors: int = 0


def transient(error: Exception) -> bool:
    if isinstance(error, TimeoutError):
        return True
    if not isinstance(error, DBAPIError):
        return False
    cause = error.orig
    code = getattr(cause, "sqlstate", None)
    if code:
        # Query cancellation (57014) can be intentional. Never automatically retry it.
        return code in {
            "08000",
            "08001",
            "08003",
            "08006",
            "08007",
            "40001",
            "40P01",
            "55P03",
            "57P01",
            "57P02",
            "57P03",
            "53300",
        }
    return error.connection_invalidated or isinstance(cause, psycopg.OperationalError)


def process_with_retry(processor, event, limits, stats, stop, context):
    deadline = monotonic() + limits.budget_ms / 1000
    delay = limits.initial_ms
    for attempt in range(1, limits.attempts + 1):
        try:
            return processor.process(event)
        except DBAPIError as error:
            if not transient(error):
                raise
            failure = error
        except TimeoutError as error:
            failure = error
        stats.transient_failures += 1
        if attempt == limits.attempts or monotonic() + delay / 1000 >= deadline:
            stats.exhausted += 1
            raise failure
        logger.warning(
            "database retry scheduled",
            extra={**context, "attempt": attempt + 1, "delay_ms": delay},
        )
        if stop.wait(delay / 1000):
            raise InterruptedError("Stopped during database retry") from failure
        if monotonic() >= deadline:
            stats.exhausted += 1
            raise failure
        stats.retries += 1
        delay = min(delay * 2, limits.max_ms)
