from pathlib import Path
from typing import Annotated, Literal

from pydantic import (
    BaseModel,
    ConfigDict,
    Field,
    SecretStr,
    StringConstraints,
    model_validator,
)
from pydantic_settings import BaseSettings, SettingsConfigDict
from sqlalchemy import URL

Name = Annotated[str, StringConstraints(strip_whitespace=True, min_length=1)]
Topic = Annotated[
    str, StringConstraints(pattern=r"^[a-zA-Z0-9_-][a-zA-Z0-9._-]{0,248}$")
]


class Rules(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True, allow_inf_nan=False)
    min_history: int = Field(default=5, ge=2)
    velocity: int = Field(default=5, ge=2)
    strong_velocity: int = Field(default=10, ge=3)
    spend_ratio: float = Field(default=3, gt=1)
    strong_spend_ratio: float = Field(default=6, gt=1)

    @model_validator(mode="after")
    def ordered(self):
        if (
            self.velocity >= self.strong_velocity
            or self.spend_ratio >= self.strong_spend_ratio
        ):
            raise ValueError("Strong thresholds must exceed ordinary thresholds")
        return self


class Recovery(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True, allow_inf_nan=False)
    attempts: int = Field(default=4, ge=1, le=10)
    initial_ms: int = Field(default=250, ge=1, le=10000)
    max_ms: int = Field(default=2000, ge=1, le=10000)
    budget_ms: int = Field(default=15000, ge=1, le=60000)
    connect_seconds: int = Field(default=3, ge=2, le=10)
    pool_seconds: int = Field(default=3, ge=1, le=10)
    lock_ms: int = Field(default=2000, ge=1, le=10000)
    statement_ms: int = Field(default=5000, ge=2, le=15000)
    dlq_ms: int = Field(default=5000, ge=500, le=15000)

    @model_validator(mode="after")
    def bounds(self):
        if self.initial_ms > self.max_ms or self.lock_ms >= self.statement_ms:
            raise ValueError("Invalid retry delay or database timeout bounds")
        return self


class Settings(BaseSettings):
    model_config = SettingsConfigDict(
        env_file=".env", hide_input_in_errors=True, env_nested_delimiter="__"
    )
    model_dir: Path = Path("artifacts/ml")
    rules: Rules = Rules()
    recovery: Recovery = Recovery()
    app_env: Literal["development", "test", "production"] = "development"
    log_level: Literal["DEBUG", "INFO", "WARNING", "ERROR", "CRITICAL"] = "INFO"
    postgres_host: Name = "127.0.0.1"
    postgres_port: int = Field(default=5432, ge=1, le=65535)
    postgres_user: Name
    postgres_db: Name
    postgres_password: SecretStr = Field(min_length=1)
    kafka_bootstrap_servers: Name = "127.0.0.1:9092"
    transaction_topic: Topic = "transactions.v1"
    dead_letter_topic: Topic = "transactions.dlq.v1"
    consumer_group_id: Name = "fraud-detector-v1"

    @model_validator(mode="after")
    def distinct_topics(self):
        if self.transaction_topic == self.dead_letter_topic:
            raise ValueError("Topics must differ")
        return self

    @property
    def database_url(self) -> URL:
        return URL.create(
            "postgresql+psycopg",
            self.postgres_user,
            self.postgres_password.get_secret_value(),
            self.postgres_host,
            self.postgres_port,
            self.postgres_db,
        )
