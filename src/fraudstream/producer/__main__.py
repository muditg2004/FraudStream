import argparse
import json
import logging
import signal
from dataclasses import asdict
from threading import Event

from pydantic import ValidationError

from fraudstream.common.config import Settings
from fraudstream.common.logging import configure_logging
from fraudstream.producer.publisher import kafka_producer, publish
from fraudstream.producer.simulation import Simulation


def parse(argv=None):
    parser = argparse.ArgumentParser(
        description="Stream synthetic transactions to Kafka"
    )
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--count", type=int, help="finite event count (default 100)")
    mode.add_argument("--continuous", action="store_true")
    parser.add_argument("--tps", type=float, default=10)
    parser.add_argument("--accounts", type=int)
    parser.add_argument("--seed", type=int)
    parser.add_argument("--simulation-id")
    parser.add_argument(
        "--start", help="Replay from ISO 8601 timestamp with offset (omit for live UTC)"
    )
    parser.add_argument("--anomaly-rate", type=float)
    args = parser.parse_args(argv)
    if args.count is not None and args.count < 1:
        parser.error("count must be positive")
    if not 0.01 <= args.tps <= 100000:
        parser.error("tps must be between 0.01 and 100000")
    try:
        simulation = Simulation(
            **{
                k: v
                for k, v in vars(args).items()
                if k in Simulation.model_fields and v is not None
            }
        )
    except ValidationError as error:
        parser.error(str(error))
    return simulation, None if args.continuous else args.count or 100, args.tps


def main(argv=None):
    simulation, count, tps = parse(argv)
    settings = Settings()
    configure_logging("producer", settings.log_level)
    stop = Event()

    def shutdown(signum, frame):
        stop.set()

    for sig in (signal.SIGINT, signal.SIGTERM):
        signal.signal(sig, shutdown)
    report = publish(
        kafka_producer(settings.kafka_bootstrap_servers),
        settings.transaction_topic,
        simulation,
        count,
        tps,
        stop,
    )
    logging.getLogger("fraudstream.producer").log(
        logging.INFO if report.successful else logging.ERROR,
        "publication stopped" if report.successful else "publication incomplete",
        extra={"topic": settings.transaction_topic},
    )
    print(
        json.dumps(
            {
                **asdict(report),
                "acknowledged_per_second": report.acknowledged_per_second,
                "interrupted": stop.is_set(),
            }
        ),
        flush=True,
    )
    return 0 if report.successful else 1


if __name__ == "__main__":
    raise SystemExit(main())
