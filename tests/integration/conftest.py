from uuid import uuid4

import pytest
from alembic import command
from alembic.config import Config

from fraudstream.common.config import Settings
from fraudstream.database.session import make_engine


@pytest.fixture(scope="module")
def database():
    settings = Settings()
    name = "fs_test_" + uuid4().hex
    admin = make_engine(settings)
    engine = make_engine(settings.model_copy(update={"postgres_db": name}))
    with admin.connect().execution_options(isolation_level="AUTOCOMMIT") as conn:
        conn.exec_driver_sql(f"CREATE DATABASE {name}")
        try:
            with engine.connect() as db:
                config = Config("alembic.ini")
                config.attributes["connection"] = db
                command.upgrade(config, "head")
            yield engine
        finally:
            engine.dispose()
            conn.exec_driver_sql(f"DROP DATABASE {name}")
    admin.dispose()
