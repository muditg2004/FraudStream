import hashlib
import json
import platform
from importlib.metadata import version
from io import BytesIO
from pathlib import Path

import joblib
from sklearn.pipeline import Pipeline
from sklearn.utils.validation import check_is_fitted

from fraudstream.features.transaction import NAMES, VERSION

RECIPE_VERSION = 1


def recipe_id(spec):
    return "m3-" + digest(json.dumps(spec, sort_keys=True).encode())[:16]


def dependencies():
    return {
        key: version(key)
        for key in (
            "numpy",
            "pandas",
            "scikit-learn",
            "joblib",
            "scipy",
            "matplotlib",
            "pydantic",
        )
    }


def digest(data: bytes):
    return hashlib.sha256(data).hexdigest()


def save(directory: Path, model, details):
    file = directory / "pipeline.joblib"
    joblib.dump(model, file, compress=3)
    metadata = {
        **details,
        "format_version": 1,
        "feature_version": VERSION,
        "features": list(NAMES),
        "python": platform.python_version(),
        "dependencies": dependencies(),
        "sha256": digest(file.read_bytes()),
    }
    raw = json.dumps(metadata, indent=2, sort_keys=True, allow_nan=False).encode()
    (directory / "metadata.json").write_bytes(raw)
    (directory / "metadata.sha256").write_text(digest(raw), encoding="ascii")
    return metadata


def load(directory: Path):
    """Only call on trusted local output. Checksums do not authenticate Joblib."""
    raw = (directory / "metadata.json").read_bytes()
    if digest(raw) != (directory / "metadata.sha256").read_text(encoding="ascii"):
        raise ValueError("Metadata checksum mismatch")
    meta = json.loads(raw)
    if not isinstance(meta, dict) or not isinstance(meta.get("training"), dict):
        raise ValueError("Invalid model metadata")
    spec = meta["training"]
    threshold = meta.get("threshold")
    if (
        type(meta.get("format_version")) is not int
        or meta["format_version"] != 1
        or type(meta.get("feature_version")) is not int
        or meta["feature_version"] != VERSION
        or meta.get("features") != list(NAMES)
        or meta.get("dependencies") != dependencies()
        or spec.get("dependencies") != meta["dependencies"]
        or spec.get("feature_version") != VERSION
        or spec.get("recipe") != RECIPE_VERSION
        or meta.get("model_version") != recipe_id(spec)
        or not isinstance(meta.get("python"), str)
        or meta["python"].split(".")[:2] != list(platform.python_version_tuple()[:2])
        or type(threshold) not in (int, float)
        or not 0 <= threshold <= 1
        or threshold != meta.get("validation", {}).get("threshold")
        or threshold != meta.get("test", {}).get("threshold")
        or not isinstance(meta.get("estimator"), str)
    ):
        raise ValueError("Incompatible model metadata")
    data = (directory / "pipeline.joblib").read_bytes()
    if digest(data) != meta.get("sha256"):
        raise ValueError("Model checksum mismatch")
    model = joblib.load(BytesIO(data))
    if not isinstance(model, Pipeline):
        raise ValueError("Expected a pipeline")
    check_is_fitted(model)
    if (
        list(getattr(model, "feature_names_in_", ())) != list(NAMES)
        or list(getattr(model, "classes_", ())) not in ([0, 1], [1, 0])
        or type(model[-1]).__name__ != meta["estimator"]
    ):
        raise ValueError("Incompatible pipeline")
    return model, meta
