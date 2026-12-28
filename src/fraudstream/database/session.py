from sqlalchemy import Engine, create_engine
from sqlalchemy.orm import sessionmaker

from fraudstream.common.config import Settings


def consumer_engine(settings: Settings) -> Engine:
    limits = settings.recovery
    return create_engine(
        settings.database_url,
        pool_pre_ping=True,
        hide_parameters=True,
        pool_timeout=limits.pool_seconds,
        connect_args={
            "connect_timeout": limits.connect_seconds,
            "options": f"-c timezone=UTC -c lock_timeout={limits.lock_ms} -c statement_timeout={limits.statement_ms}",
        },
    )


def make_engine(settings: Settings, *, api: bool = False) -> Engine:
    options = "-c timezone=UTC"
    if api:
        options += " -c default_transaction_read_only=on -c statement_timeout=5000"
    return create_engine(
        settings.database_url,
        pool_pre_ping=True,
        hide_parameters=True,
        pool_timeout=3 if api else 30,
        connect_args={"options": options, "connect_timeout": 3},
    )


def session_factory(engine: Engine) -> sessionmaker:
    return sessionmaker(bind=engine, expire_on_commit=False)
