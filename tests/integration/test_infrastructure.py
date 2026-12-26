from uuid import uuid4

import pytest
from alembic import command
from alembic.config import Config
from confluent_kafka.admin import AdminClient
from fastapi.testclient import TestClient
from sqlalchemy import insert, inspect, text
from sqlalchemy.exc import IntegrityError

from fraudstream.api.main import create_app
from fraudstream.common.config import Settings
from fraudstream.common.events import TransactionEvent
from fraudstream.database.models import Base, FraudAlert, RiskAssessment, Transaction
from fraudstream.database.session import make_engine, session_factory

pytestmark = pytest.mark.integration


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


def test_migration(database):
    with session_factory(database)() as session:
        assert session.scalar(text("SHOW timezone")) == "UTC"
        assert (
            session.scalar(text("SELECT version_num FROM alembic_version"))
            == "6e50888bd605"
        )
    inspector = inspect(database)
    assert set(inspector.get_table_names()) == set(Base.metadata.tables) | {
        "alembic_version"
    }
    for table in Base.metadata.sorted_tables:
        assert all(not c["nullable"] for c in inspector.get_columns(table.name))
        indexes = {tuple(i["column_names"]) for i in inspector.get_indexes(table.name)}
        for index in table.indexes:
            assert tuple(index.columns.keys()) in indexes


@pytest.fixture
def db(database):
    with database.connect() as connection:
        with connection.begin() as transaction:
            yield connection
            transaction.rollback()


def reject(db, model, data, code):
    with pytest.raises(IntegrityError) as exc, db.begin_nested():
        db.execute(insert(model), data)
    assert exc.value.orig.sqlstate == code


def test_constraints(db, event):
    tx = TransactionEvent(**event).model_dump()
    risk = dict(
        transaction_id=tx["transaction_id"],
        ml_probability=0.5,
        rule_score=0.0,
        final_risk_score=1.0,
        risk_level="HIGH",
        model_version="test",
        scoring_policy_version="test",
        feature_snapshot={},
        rule_reasons=[],
    )
    alert = dict(
        transaction_id=tx["transaction_id"],
        alert_id=uuid4(),
        risk_level="HIGH",
        reasons=[],
    )
    reject(db, Transaction, tx | {"amount_minor": 0}, "23514")
    reject(db, RiskAssessment, risk, "23503")
    db.execute(insert(Transaction), tx)
    reject(db, Transaction, tx, "23505")
    reject(db, FraudAlert, alert, "23503")
    for key in ("ml_probability", "rule_score", "final_risk_score"):
        for value in (-0.01, 1.01):
            reject(db, RiskAssessment, risk | {key: value}, "23514")
    reject(db, RiskAssessment, risk | {"risk_level": "NONE"}, "23514")
    db.execute(insert(RiskAssessment), risk)
    reject(db, FraudAlert, alert | {"risk_level": "NONE"}, "23514")
    db.execute(insert(FraudAlert), alert)
    reject(db, FraudAlert, alert | {"alert_id": uuid4()}, "23505")


def test_topics():
    settings = Settings()
    client = AdminClient({"bootstrap.servers": settings.kafka_bootstrap_servers})
    metadata = client.list_topics(timeout=10)
    assert metadata.brokers
    for name, count in [
        (settings.transaction_topic, 3),
        (settings.dead_letter_topic, 1),
    ]:
        topic = metadata.topics[name]
        assert topic.error is None and len(topic.partitions) == count
        for partition in topic.partitions.values():
            assert partition.leader >= 0 and len(partition.replicas) == 1


def test_health(database):
    with TestClient(create_app(database)) as client:
        assert client.get("/health/live").status_code == 200
        assert client.get("/health/ready").status_code == 200


def test_outage():
    unavailable = make_engine(
        Settings().model_copy(update={"postgres_host": "127.0.0.1", "postgres_port": 1})
    )
    try:
        with TestClient(create_app(unavailable)) as client:
            assert client.get("/health/live").status_code == 200
            response = client.get("/health/ready")
            assert response.status_code == 503
            assert response.json() == {"detail": "database unavailable"}
    finally:
        unavailable.dispose()
