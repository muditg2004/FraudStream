"""Frozen M7 replay. Run from the checkout root in the dedicated Compose lab."""

import argparse
import json
import os
import platform
import subprocess
from datetime import UTC, datetime
from hashlib import sha256
from itertools import islice
from pathlib import Path
from time import monotonic
from uuid import uuid4

from alembic import command
from alembic.config import Config
from sqlalchemy import select

from fraudstream.common.config import Rules, Settings
from fraudstream.consumer.service import Processor
from fraudstream.database.models import Base, RiskAssessment, Transaction
from fraudstream.database.session import make_engine, session_factory
from fraudstream.detection.inference import Predictor
from fraudstream.detection.policy import POLICY_VERSION
from fraudstream.ml.artifact import dependencies
from fraudstream.producer import simulation
from fraudstream.producer.simulation import Simulation, samples

MODEL = "m3-3b6643912702b142"
DIGEST = "d6f997d2c80a0da5d53d97736cd7fc121e6d8b394a613f43253384997d750191"
THRESHOLD = 0.07292862986252742
RULES = Rules(
    min_history=5, velocity=5, strong_velocity=10, spend_ratio=3, strong_spend_ratio=6
)
PLAN = tuple(
    Simulation(
        seed=71 + i,
        accounts=150,
        anomaly_rate=0.02,
        simulation_id="m7-eval-" + letter,
        start=f"2027-01-0{i + 1}T00:00:00Z",
    )
    for i, letter in enumerate("abc")
)
SIZE = 3000


def save(path, data):
    with path.open("x", encoding="utf8") as f:
        json.dump(data, f, allow_nan=False, indent=2)


def docker(*args):
    return subprocess.check_output(["docker", *args], timeout=25, text=True).strip()


def check_volume(service, name, destination):
    cid = docker("compose", "-p", "fsm7lab", "ps", "-q", service)
    if not cid or not any(
        m.get("Name") == name and m["Destination"] == destination
        for m in json.loads(docker("inspect", "--format", "{{json .Mounts}}", cid))
    ):
        raise ValueError("Incorrect lab volume")


def check_lab(settings):
    if (
        os.getenv("COMPOSE_PROJECT_NAME") != "fsm7lab"
        or settings.postgres_host != "127.0.0.1"
        or settings.postgres_port != 5432
    ):
        raise ValueError("Dedicated local fsm7lab required")
    compose = ["compose", "-p", "fsm7lab"]
    check_volume("postgres", "fsm7lab_pgdata", "/var/lib/postgresql/data")
    if (
        docker(*compose, "port", "postgres", "5432") != "127.0.0.1:5432"
        or docker(*compose, "exec", "-T", "postgres", "printenv", "POSTGRES_DB")
        != settings.postgres_db
    ):
        raise ValueError("Incorrect lab database binding")


def fresh_database(settings):
    check_lab(settings)
    name = "fs_eval_" + uuid4().hex
    admin = make_engine(settings)
    try:
        with admin.connect().execution_options(isolation_level="AUTOCOMMIT") as db:
            db.exec_driver_sql(f"CREATE DATABASE {name} TEMPLATE template0")
    finally:
        admin.dispose()
    engine = make_engine(settings.model_copy(update={"postgres_db": name}))
    with engine.begin() as conn:
        if conn.exec_driver_sql("SELECT current_database()").scalar_one() != name:
            raise RuntimeError("Unexpected database")
        cfg = Config("alembic.ini")
        cfg.attributes["connection"] = conn
        command.upgrade(cfg, "head")
        if conn.exec_driver_sql(
            "SELECT version_num FROM alembic_version"
        ).scalar_one() != "6e50888bd605" or any(
            conn.execute(select(t).limit(1)).first()
            for t in Base.metadata.sorted_tables
        ):
            raise RuntimeError("Expected empty migrated database")
    return engine


def population(config, n):
    return list(islice(samples(config), n))


def match(labels, rows):
    indexed = {}
    for row in rows:
        key = row.transaction_id
        if key in indexed:
            raise ValueError("Duplicate assessment")
        indexed[key] = row
    if indexed.keys() != labels.keys():
        raise ValueError("Label/assessment mismatch")
    return [(labels[key], indexed[key]) for key in labels]


def replay(processor, plan, n):
    labels = {}
    accounts = set()
    for config in plan:
        cohort = population(config, n)
        current = {s.event.account_id for s in cohort}
        if current & accounts:
            raise ValueError("Overlapping accounts")
        accounts.update(current)
        previous = None
        for i, sample in enumerate(cohort, 1):
            event = sample.event
            if event.transaction_id in labels or (
                previous and event.event_time <= previous
            ):
                raise ValueError("Duplicate ID or unordered event")
            previous = event.event_time
            labels[event.transaction_id] = (config.simulation_id, sample.anomalous)
            if processor.process(event) is None:
                raise RuntimeError("Unexpected duplicate")
            if i % 500 == 0:
                print(config.simulation_id, i, flush=True)
    with processor.sessions() as db:
        if set(db.scalars(select(Transaction.transaction_id))) != labels.keys():
            raise ValueError("Transaction mismatch")
        pairs = match(labels, db.scalars(select(RiskAssessment)))
        decisions = []
        for (group, target), row in pairs:
            snap = row.feature_snapshot
            model = processor.predictor
            if (
                row.model_version != model.model_version
                or snap["artifact_sha256"] != model.artifact_sha256
                or snap["ml_threshold"] != model.threshold
                or snap["ml_positive"] != (row.ml_probability >= model.threshold)
                or row.scoring_policy_version != POLICY_VERSION
                or snap["rules"] != processor.rules.model_dump()
            ):
                raise ValueError("Unexpected decision provenance")
            decisions.append(
                dict(
                    group=group,
                    id=str(row.transaction_id),
                    target=target,
                    ml=row.ml_probability,
                    rule=row.rule_score,
                    hybrid=row.final_risk_score,
                    level=row.risk_level,
                    snapshot=snap,
                    reasons=row.rule_reasons,
                )
            )
    return decisions


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--model-dir", type=Path, default=Path("artifacts/ml"))
    parser.add_argument(
        "--output", type=Path, default=Path("artifacts/hybrid-evaluation")
    )
    args = parser.parse_args()
    out = args.output.resolve()
    if not out.is_relative_to(Path("artifacts").resolve()) or any(
        out.is_relative_to(p.resolve()) for p in (args.model_dir, Path("artifacts/ml"))
    ):
        parser.error("Choose a fresh artifacts subdirectory outside model storage")
    settings = Settings()
    predictor = Predictor(args.model_dir)
    if (
        predictor.model_version,
        predictor.artifact_sha256,
        predictor.threshold,
        POLICY_VERSION,
    ) != (MODEL, DIGEST, THRESHOLD, "hybrid-v1") or settings.rules != RULES:
        raise ValueError("Frozen configuration mismatch")
    out.mkdir(parents=True, exist_ok=False)
    engine = fresh_database(settings)
    try:
        save(
            out / "manifest.json",
            dict(
                created=datetime.now(UTC).isoformat(),
                database=engine.url.database,
                revision="6e50888bd605",
                model=MODEL,
                sha256=DIGEST,
                threshold=THRESHOLD,
                policy=POLICY_VERSION,
                rules=RULES.model_dump(),
                operating_points=[
                    "ml >= threshold",
                    "rule > 0",
                    "MEDIUM or HIGH",
                    "HIGH",
                ],
                populations=[p.model_dump(mode="json") for p in PLAN],
                size_each=SIZE,
                generator_sha256=sha256(
                    Path(simulation.__file__).read_bytes()
                ).hexdigest(),
                python=platform.python_version(),
                platform=platform.platform(),
                dependencies=dependencies(),
                postgres=engine.dialect.server_version_info,
                docker=docker(
                    "info", "--format", "{{.ServerVersion}} {{.NCPU}} {{.MemTotal}}"
                ),
                base=subprocess.check_output(
                    ["git", "rev-parse", "HEAD"], text=True
                ).strip(),
            ),
        )
        start = monotonic()
        rows = replay(Processor(session_factory(engine), predictor, RULES), PLAN, SIZE)
        elapsed = monotonic() - start
        save(out / "decisions.json", rows)
        save(out / "timing.json", dict(replay_seconds=elapsed, records=len(rows)))
        print(len(rows), elapsed)
    finally:
        engine.dispose()


if __name__ == "__main__":
    main()
