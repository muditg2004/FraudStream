from typing import Annotated, Literal

from pydantic import Field, SecretStr, StringConstraints, model_validator
from pydantic_settings import BaseSettings, SettingsConfigDict
from sqlalchemy import URL

Name = Annotated[str, StringConstraints(strip_whitespace=True, min_length=1)]
Topic = Annotated[
    str, StringConstraints(pattern=r"^[a-zA-Z0-9_-][a-zA-Z0-9._-]{0,248}$")
]


class Settings(BaseSettings):
    model_config = SettingsConfigDict(env_file=".env", hide_input_in_errors=True)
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
