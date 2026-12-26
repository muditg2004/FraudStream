from datetime import UTC, datetime, timedelta
from itertools import islice

import pandas as pd
from pydantic import AwareDatetime, BaseModel, ConfigDict, Field

from fraudstream.features.transaction import extract
from fraudstream.producer.simulation import Sample, Simulation, samples


class Config(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True)
    size: int = Field(default=100000, ge=20)
    accounts: int = Field(default=5000, ge=7, le=1000000)
    seed: int = Field(default=42, ge=0, le=2**32 - 3)
    anomaly_rate: float = Field(default=0.02, gt=0, lt=1)
    start: AwareDatetime = datetime(2026, 1, 1, tzinfo=UTC)
    simulation_id: str = Field(default="offline-v1", pattern=r"^\S{1,100}$")


def split(n):
    train = n * 70 // 100
    validation = n * 15 // 100
    return train, validation, n - train - validation


def row(sample: Sample):
    return {
        **sample.event.model_dump(),
        **extract(sample.event),
        "target": int(sample.anomalous),
    }


def generate(config: Config):
    frames = {}
    summary = {}
    seen_ids = set()
    seen_accounts = set()
    start = config.start.astimezone(UTC)
    for i, (name, size, population) in enumerate(
        zip(
            ("train", "validation", "test"),
            split(config.size),
            split(config.accounts),
            strict=True,
        )
    ):
        simulation = Simulation(
            accounts=population,
            seed=config.seed + i,
            simulation_id=f"{config.simulation_id}-{name}",
            start=start,
            anomaly_rate=config.anomaly_rate,
        )
        frame = pd.DataFrame.from_records(
            row(s) for s in islice(samples(simulation), size)
        )
        ids = set(frame.transaction_id)
        accounts = set(frame.account_id)
        if (
            len(ids) != size
            or seen_ids.intersection(ids)
            or seen_accounts.intersection(accounts)
        ):
            raise ValueError("Duplicate transaction or overlapping population")
        if (
            frame.event_time.min() < start
            or not frame.event_time.is_monotonic_increasing
        ):
            raise ValueError("Invalid event chronology")
        if frame.target.nunique() != 2:
            raise ValueError(
                f"{name} needs both classes. Increase sample size or change the seed."
            )
        seen_ids.update(ids)
        seen_accounts.update(accounts)
        start = frame.event_time.max().to_pydatetime() + timedelta(milliseconds=100)
        frames[name] = frame
        summary[name] = {
            "simulation": simulation.model_dump(mode="json"),
            "size": size,
            "accounts": len(accounts),
            "positives": int(frame.target.sum()),
            "prevalence": float(frame.target.mean()),
            "last_event": frame.event_time.max().isoformat(),
        }
    return frames, summary
