import argparse
import json
import logging
import signal
from dataclasses import asdict
from pathlib import Path
from threading import Event
from time import monotonic

from sqlalchemy import text

from fraudstream.common.config import Settings
from fraudstream.common.logging import configure_logging
from fraudstream.consumer.dead_letter import DeadLetters
from fraudstream.consumer.service import Processor
from fraudstream.consumer.stream import Counters, Ownership, client, consume
from fraudstream.database.session import consumer_engine, session_factory
from fraudstream.detection.inference import Predictor

logger = logging.getLogger("fraudstream.consumer")


def main(argv=None):
    parser = argparse.ArgumentParser(
        description="Consume until interrupted or count reached"
    )
    parser.add_argument("--count", type=int)
    parser.add_argument("--model-dir", type=Path)
    args = parser.parse_args(argv)
    if args.count is not None and args.count < 1:
        parser.error("--count must be positive")
    settings = Settings()
    configure_logging("consumer", settings.log_level)
    stop = Event()
    for sig in (signal.SIGINT, signal.SIGTERM):
        signal.signal(sig, lambda *_: stop.set())
    stats = Counters()
    start = monotonic()
    engine = consumer_engine(settings)
    stage = "trusted model missing or incompatible"
    try:
        predictor = Predictor(args.model_dir or settings.model_dir)
        stage = "database unavailable or migrations missing"
        with engine.connect() as db:
            if (
                db.scalar(text("SELECT version_num FROM alembic_version"))
                != "6e50888bd605"
            ):
                raise RuntimeError("Expected migration missing")
            db.execute(
                text(
                    "SELECT 1 FROM transactions, account_state, risk_assessments, fraud_alerts LIMIT 0"
                )
            )
        processor = Processor(session_factory(engine), predictor, settings.rules)
        stage = "consumer stopped on unresolved failure"
        logger.info(
            "consumer starting",
            extra=dict(
                topic=settings.transaction_topic,
                group_id=settings.consumer_group_id,
                model_version=predictor.model_version,
            ),
        )
        owner = Ownership(stats)
        dlq = DeadLetters(settings)
        consume(
            client(settings, owner),
            settings.transaction_topic,
            processor,
            stats,
            stop,
            args.count,
            ownership=owner,
            limits=settings.recovery,
            dlq=dlq,
        )
    except Exception as error:
        logger.error(stage, extra={"error_type": type(error).__name__})
        return 1
    finally:
        engine.dispose()
        print(
            json.dumps(
                {
                    **asdict(stats),
                    "elapsed_seconds": monotonic() - start,
                    "interrupted": stop.is_set(),
                }
            ),
            flush=True,
        )
    logger.info("consumer closed")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
