import argparse
from datetime import UTC, datetime
from pathlib import Path
from time import perf_counter

import numpy as np

from fraudstream.features.transaction import NAMES, VERSION
from fraudstream.ml.artifact import (
    RECIPE_VERSION,
    dependencies,
    digest,
    load,
    recipe_id,
    save,
)
from fraudstream.ml.data import Config, generate
from fraudstream.ml.evaluation import (
    AP_TOLERANCE,
    best_threshold,
    candidates,
    metrics,
    operating_point,
    probabilities,
    select,
)
from fraudstream.ml.report import charts, eda, write
from fraudstream.producer import simulation


def train(config: Config, out: Path):
    started = perf_counter()
    out.mkdir(parents=True, exist_ok=True)
    frames, summary = generate(config)
    training, validation = frames["train"], frames["validation"]
    eda(training, summary, out)
    models = {}
    predictions = {}
    scores = {}
    parameters = {}
    fit_seconds = {}
    y = validation.target
    for name, model in candidates(config.seed):
        before = perf_counter()
        model.fit(training[list(NAMES)], training.target)
        fit_seconds[name] = perf_counter() - before
        models[name] = model
        parameters[name] = model[-1].get_params()
        predictions[name] = probabilities(model, validation[list(NAMES)])
        scores[name] = metrics(y, predictions[name])
    selected = select(scores)
    pipeline = models[selected]
    val = predictions[selected]
    threshold = best_threshold(y, val)
    comparisons = [
        operating_point(y, val, t)
        for t in sorted({0.01, 0.02, 0.05, 0.1, 0.25, 0.5, 0.75, threshold})
    ]
    spec = dict(
        config=config.model_dump(mode="json"),
        generator_sha256=digest(
            Path(simulation.__file__).read_text(encoding="utf8").encode()
        ),
        parameters=parameters,
        ap_tolerance=AP_TOLERANCE,
        feature_version=VERSION,
        dependencies=dependencies(),
        recipe=RECIPE_VERSION,
    )
    model_version = recipe_id(spec)
    # Only the frozen pipeline and operating point see the holdout.
    test = frames["test"]
    final = metrics(test.target, probabilities(pipeline, test[list(NAMES)]), threshold)
    charts(out, y, predictions, scores, final)
    details = dict(
        model_version=model_version,
        training=spec,
        partitions=summary,
        selected=selected,
        estimator=type(pipeline[-1]).__name__,
        threshold=threshold,
        thresholds=comparisons,
        candidates=scores,
        validation=metrics(y, val, threshold),
        test=final,
        created_at=datetime.now(UTC).isoformat(),
        fit_seconds=fit_seconds,
    )
    metadata = save(out, pipeline, details)
    restored, _ = load(out)
    np.testing.assert_allclose(
        probabilities(restored, validation[list(NAMES)]), val, rtol=1e-12, atol=1e-15
    )
    write(
        out / "run.json",
        {
            "seconds": perf_counter() - started,
            "bytes": (out / "pipeline.joblib").stat().st_size,
            "reload_verified": True,
        },
    )
    return metadata


def main():
    parser = argparse.ArgumentParser(
        description="Train and evaluate offline synthetic anomaly models"
    )
    parser.add_argument("--size", type=int)
    parser.add_argument("--accounts", type=int)
    parser.add_argument("--anomaly-rate", type=float)
    parser.add_argument("--seed", type=int)
    parser.add_argument("--start")
    parser.add_argument("--simulation-id")
    parser.add_argument("--output", type=Path, default=Path("artifacts/ml"))
    args = vars(parser.parse_args())
    out = args.pop("output")
    result = train(Config(**{k: v for k, v in args.items() if v is not None}), out)
    print(out, result["model_version"], result["selected"], result["test"])


if __name__ == "__main__":
    main()
