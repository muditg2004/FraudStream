import json
import shutil
from math import log1p
from types import SimpleNamespace
from unittest.mock import Mock

import numpy as np
import pandas as pd
import pytest

from fraudstream.common.events import TransactionEvent
from fraudstream.detection.inference import Predictor
from fraudstream.features.transaction import NAMES, extract
from fraudstream.ml import artifact
from fraudstream.ml.artifact import digest, load, recipe_id
from fraudstream.ml.data import Config, generate
from fraudstream.ml.evaluation import (
    best_threshold,
    candidates,
    metrics,
    probabilities,
    select,
)
from fraudstream.ml.train import train
from fraudstream.producer.simulation import CATEGORIES, CHANNELS

pytestmark = pytest.mark.unit
SMALL = Config(size=3000, accounts=150, anomaly_rate=0.05)


def test_splits():
    frames, info = generate(SMALL)
    again, duplicate = generate(SMALL)
    assert info == duplicate
    assert [len(f) for f in frames.values()] == [2100, 450, 450]
    seen = set()
    for name, frame in frames.items():
        pd.testing.assert_frame_equal(frame, again[name])
        assert set(frame.target) == {0, 1}
        assert seen.isdisjoint(frame.account_id)
        seen.update(frame.account_id)
    all_rows = pd.concat(frames.values())
    assert all_rows.transaction_id.is_unique
    assert all_rows.event_time.is_monotonic_increasing and all_rows.event_time.is_unique
    with pytest.raises(ValueError, match="both classes"):
        generate(Config(size=20, anomaly_rate=1e-12))


def test_features(event):
    for category in CATEGORIES:
        for channel in CHANNELS:
            model = TransactionEvent(
                **(event | dict(channel=channel, merchant_category=category))
            )
            row = extract(model)
            assert (
                tuple(row)
                == NAMES
                == ("log_amount_paise", "merchant_category", "channel")
            )
            assert tuple(row.values()) == (log1p(model.amount_minor), category, channel)
    with pytest.raises(TypeError):
        extract(event)


def test_train_only():
    data, _ = generate(SMALL)
    frame = data["train"]
    pipeline = dict(candidates(42))["logistic"]
    pipeline.fit(frame[list(NAMES)], frame.target)
    scaler = pipeline[0].named_transformers_["amount"]
    assert scaler.n_samples_seen_ == 2100
    assert scaler.mean_[0] == pytest.approx(frame.log_amount_paise.mean())
    validation = data["validation"][list(NAMES)].copy()
    validation["channel"] = "unknown"
    assert np.all(pipeline[0].transform(validation)[:, -3:] == 0)
    assert scaler.n_samples_seen_ == 2100


def test_metrics_and_ties():
    y = np.array([1, 0, 0, 1])
    scores = np.array([0.9, 0.8, 0.7, 0.6])
    assert best_threshold(y, scores) == 0.9
    result = metrics(y, scores, 0.8)
    assert result["confusion_matrix"] == [[1, 1], [1, 1]]
    assert result["precision"] == result["recall"] == result["f1"] == 0.5
    assert result["average_precision"] == 0.75 and result["roc_auc"] == 0.5
    assert result["predicted_positive_rate"] == 0.5
    assert (
        select(
            {
                "simple": {"average_precision": 0.2},
                "complex": {"average_precision": 0.20005},
            }
        )
        == "simple"
    )


def test_positive_class():
    for value in [0.1, np.nan, np.inf, -0.1, 1.1]:
        model = SimpleNamespace(
            classes_=[1, 0], predict_proba=lambda x: np.array([[value, 0.9]])
        )
        if value == 0.1:
            assert probabilities(model, None)[0] == 0.1
        else:
            with pytest.raises(ValueError):
                probabilities(model, None)


@pytest.fixture(scope="module")
def trained(tmp_path_factory):
    path = tmp_path_factory.mktemp("models")
    meta = train(SMALL, path)
    assert set(meta["candidates"]) == {
        "dummy",
        "logistic",
        "logistic_balanced",
        "forest",
        "forest_balanced",
    }
    assert meta["selected"] == select(meta["candidates"])
    assert 0.5 in {r["threshold"] for r in meta["thresholds"]}
    assert meta["validation"]["f1"] == max(r["f1"] for r in meta["thresholds"])
    assert json.loads((path / "run.json").read_text())["reload_verified"]
    return path


def test_inference(trained, event, monkeypatch):
    model, metadata = load(trained)
    spy = Mock(wraps=artifact.joblib.load)
    monkeypatch.setattr(artifact.joblib, "load", spy)
    service = Predictor(trained)
    assert service.model_version == metadata["model_version"]
    assert service.threshold == metadata["threshold"]
    transaction = TransactionEvent(**event)
    expected = probabilities(model, pd.DataFrame([extract(transaction)]))[0]
    for _ in range(2):
        assert service.predict(transaction) == pytest.approx(
            expected, rel=1e-12, abs=1e-15
        )
    spy.assert_called_once()
    assert 0 <= expected <= 1


@pytest.fixture
def local_copy(trained, tmp_path):
    shutil.copytree(trained, tmp_path, dirs_exist_ok=True)
    return tmp_path


@pytest.fixture
def block_deserialization(monkeypatch):
    monkeypatch.setattr(
        artifact.joblib, "load", lambda *args: pytest.fail("Unexpected deserialization")
    )


@pytest.mark.parametrize(
    "name", ["metadata.json", "metadata.sha256", "pipeline.joblib"]
)
def test_missing_file(local_copy, block_deserialization, name):
    (local_copy / name).unlink()
    with pytest.raises(FileNotFoundError):
        Predictor(local_copy)


@pytest.mark.parametrize("name", ["metadata.json", "pipeline.joblib"])
def test_integrity(local_copy, block_deserialization, name):
    file = local_copy / name
    file.write_bytes(file.read_bytes() + b" ")
    with pytest.raises(ValueError, match="checksum"):
        Predictor(local_copy)


@pytest.mark.parametrize(
    "change",
    [
        None,
        {"format_version": 2},
        {"format_version": True},
        {"feature_version": 999},
        {"features": list(reversed(NAMES))},
        {"dependencies": {"numpy": "0.0"}},
        {"python": "2.7.18"},
        {"model_version": "m3-invalid"},
        *(
            {"threshold": v}
            for v in [True, None, -0.01, 1.01, np.inf, -np.inf, np.nan, 0.123]
        ),
    ],
)
def test_reject_metadata_before_joblib(local_copy, block_deserialization, change):
    manifest = local_copy / "metadata.json"
    raw = (
        b"{"
        if change is None
        else json.dumps(json.loads(manifest.read_bytes()) | change).encode()
    )
    manifest.write_bytes(raw)
    (local_copy / "metadata.sha256").write_text(digest(raw))
    with pytest.raises(ValueError):
        Predictor(local_copy)


@pytest.mark.parametrize("classes", [None, [0], [0, 2], [0, 1, 1]])
def test_bad_classes(trained, monkeypatch, classes):
    model, _ = load(trained)
    if classes is None:
        del model[-1].classes_
    else:
        model[-1].classes_ = np.array(classes)
    monkeypatch.setattr(artifact.joblib, "load", lambda _: model)
    with pytest.raises(ValueError, match="Incompatible pipeline"):
        Predictor(trained)


@pytest.mark.parametrize("score", [np.nan, np.inf, -np.inf, -0.01, 1.01])
def test_invalid_prediction(trained, event, monkeypatch, score):
    service = Predictor(trained)
    monkeypatch.setattr(
        service._pipeline, "predict_proba", lambda _: np.array([[0.0, score]])
    )
    with pytest.raises(ValueError, match="Invalid model probability"):
        service.predict(TransactionEvent(**event))


def test_recipe_identity(trained):
    _, metadata = load(trained)
    spec = metadata["training"]
    assert recipe_id(spec) == metadata["model_version"]
    for field in (
        "recipe",
        "feature_version",
        "config",
        "parameters",
        "generator_sha256",
    ):
        assert recipe_id(spec | {field: None}) != metadata["model_version"]
