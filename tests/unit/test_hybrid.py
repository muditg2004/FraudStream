import json
from types import SimpleNamespace
from uuid import uuid4

import pytest
from pydantic import ValidationError

from fraudstream.common.events import TransactionEvent
from fraudstream.consumer.dead_letter import InvalidRecord, Reason, decode
from fraudstream.features.transaction import NAMES, extract
from fraudstream.ml.hybrid_evaluation import (
    PLAN,
    THRESHOLD,
    check_lab,
    match,
    population,
)
from fraudstream.ml.hybrid_report import metrics, signals, summarize

pytestmark = pytest.mark.unit


@pytest.mark.parametrize("field", ["account_id", "device_id", "merchant_id"])
def test_null(event, field):
    raw = json.dumps(event | {field: "ABC\x00def"}).encode()
    with pytest.raises(ValidationError):
        TransactionEvent.model_validate_json(raw)
    with pytest.raises(InvalidRecord) as error:
        decode(SimpleNamespace(value=lambda: raw))
    assert error.value.reason == Reason.SCHEMA


def test_population():
    ids = set()
    accounts = set()
    for config in PLAN:
        cohort = population(config, 12)
        current = {s.event.account_id for s in cohort}
        assert not current & accounts
        accounts.update(current)
        for s in cohort:
            assert s.event.transaction_id not in ids
            ids.add(s.event.transaction_id)
            assert set(extract(s.event)) == set(NAMES)
            assert {"target", "anomalous"}.isdisjoint(
                json.loads(s.event.model_dump_json())
            )
            assert (
                TransactionEvent.model_validate_json(s.event.model_dump_json())
                == s.event
            )


def test_linkage():
    key, other = uuid4(), uuid4()
    row = SimpleNamespace(transaction_id=key)
    extra = SimpleNamespace(transaction_id=other)
    assert match({key: True}, [row]) == [(True, row)]
    for rows in [[], [extra], [row, row], [row, extra]]:
        with pytest.raises(ValueError):
            match({key: True}, rows)


def test_metrics():
    result = metrics([0, 1, 1, 0, 0], [1, 1, 0, 0, 0], [0.8, 0.9, 0.6, 0.2, 0.1])
    assert [result[k] for k in ("tn", "fp", "fn", "tp", "predicted")] == [2, 1, 1, 1, 2]
    assert result["precision"] == result["recall"] == result["f1"] == 0.5
    assert result["specificity"] == 2 / 3 and result["fpr"] == 1 / 3
    assert result["accuracy"] == 0.6 and result["alert_rate"] == 0.4
    assert result["ap"] == pytest.approx(5 / 6)
    assert result["roc_auc"] == pytest.approx(5 / 6)


@pytest.mark.parametrize("target", [0, 1])
def test_one_class(target):
    result = metrics([target, target], [0, 0], [0.3, 0.2])
    assert result["ap"] is result["roc_auc"] is result["precision"] is None
    assert result["predicted"] == 0
    assert result["recall"] == (0 if target else None)
    assert result["f1"] == (0 if target else None)


def test_comparisons():
    rows = [
        dict(
            id=i,
            target=i == 1,
            ml=m,
            rule=r,
            hybrid=h,
            level=level,
            snapshot=dict(
                ml_threshold=THRESHOLD,
                ml_positive=i == 1,
                prior_count=i,
                rules=dict(min_history=5),
            ),
            reasons=[],
        )
        for i, (m, r, h, level) in enumerate(
            [(0, 0, 0, "LOW"), (THRESHOLD, 0, 0.5, "MEDIUM"), (0.01, 1, 1, "HIGH")]
        )
    ]
    _, scores, pred = signals(rows, THRESHOLD)
    assert pred["ml"].tolist() == [False, True, False]
    assert pred["rule"].tolist() == pred["high"].tolist() == [False, False, True]
    assert pred["hybrid"].tolist() == [False, True, True]
    assert scores["high"].tolist() == [0, 0.5, 1]
    results = summarize(rows)
    assert results == summarize(rows)
    assert results["pairs"]["ml/rule"]["left"] == [0, 1]
    assert results["pairs"]["ml/rule"]["right"] == [1, 0]
    rows[1]["snapshot"]["ml_positive"] = False
    with pytest.raises(ValueError):
        summarize(rows)


def test_wrong_project(monkeypatch):
    monkeypatch.setenv("COMPOSE_PROJECT_NAME", "development")
    with pytest.raises(ValueError):
        check_lab(None)


def test_lab_bindings(monkeypatch):
    from fraudstream.ml import hybrid_evaluation as lab

    monkeypatch.setenv("COMPOSE_PROJECT_NAME", "fsm7lab")
    settings = SimpleNamespace(
        postgres_host="127.0.0.1", postgres_port=5432, postgres_db="lab"
    )
    mount = dict(Name="fsm7lab_pgdata", Destination="/var/lib/postgresql/data")

    def docker(*args):
        if args[0] == "inspect":
            return json.dumps([mount])
        return {
            "postgres": "container",
            "kafka": "broker",
            "5432": "127.0.0.1:5432",
            "POSTGRES_DB": "lab",
        }[args[-1]]

    monkeypatch.setattr(lab, "docker", docker)
    check_lab(settings)
    settings.postgres_db = "other"
    with pytest.raises(ValueError, match="database binding"):
        check_lab(settings)
    mount.update(Name="development_kdata", Destination="/var/lib/kafka/data")
    with pytest.raises(ValueError, match="volume"):
        lab.check_volume("kafka", "fsm7lab_kdata", "/var/lib/kafka/data")
