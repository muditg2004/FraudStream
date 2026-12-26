import numpy as np
from sklearn.compose import ColumnTransformer
from sklearn.dummy import DummyClassifier
from sklearn.ensemble import RandomForestClassifier
from sklearn.linear_model import LogisticRegression
from sklearn.metrics import (
    average_precision_score,
    confusion_matrix,
    precision_recall_curve,
    roc_auc_score,
)
from sklearn.pipeline import Pipeline
from sklearn.preprocessing import OneHotEncoder, StandardScaler

from fraudstream.features.transaction import NAMES

AP_TOLERANCE = 0.0001


def candidates(seed):
    models = {"dummy": DummyClassifier(strategy="prior", random_state=seed)}
    for weight in (None, "balanced"):
        suffix = "_balanced" if weight else ""
        models["logistic" + suffix] = LogisticRegression(
            max_iter=500, class_weight=weight, random_state=seed
        )
        models["forest" + suffix] = RandomForestClassifier(
            n_estimators=60,
            max_depth=8,
            min_samples_leaf=30,
            class_weight=weight,
            random_state=seed,
            n_jobs=2,
        )
    for name, model in models.items():
        numeric = StandardScaler() if name.startswith("logistic") else "passthrough"
        transform = ColumnTransformer(
            [
                ("amount", numeric, [NAMES[0]]),
                (
                    "categories",
                    OneHotEncoder(handle_unknown="ignore", sparse_output=False),
                    list(NAMES[1:]),
                ),
            ]
        )
        yield name, Pipeline([("features", transform), ("classifier", model)])


def probabilities(model, x):
    column = list(model.classes_).index(1)
    scores = model.predict_proba(x)[:, column]
    if not np.all(np.isfinite(scores) & (scores >= 0) & (scores <= 1)):
        raise ValueError("Invalid model probability")
    return scores


def operating_point(y, scores, threshold):
    tn, fp, fn, tp = map(
        int, confusion_matrix(y, scores >= threshold, labels=[0, 1]).ravel()
    )
    return dict(
        threshold=float(threshold),
        precision=tp / max(tp + fp, 1),
        recall=tp / max(tp + fn, 1),
        f1=2 * tp / max(2 * tp + fp + fn, 1),
        false_positives=fp,
        false_negatives=fn,
        predicted_positive_rate=(tp + fp) / len(y),
        accuracy=(tp + tn) / len(y),
        confusion_matrix=[[tn, fp], [fn, tp]],
    )


def metrics(y, scores, threshold=0.5):
    return {
        **operating_point(y, scores, threshold),
        "average_precision": float(average_precision_score(y, scores)),
        "roc_auc": float(roc_auc_score(y, scores)),
        "prevalence": float(np.mean(y)),
    }


def best_threshold(y, scores):
    precision, recall, thresholds = precision_recall_curve(y, scores)
    f1 = (
        2
        * precision[:-1]
        * recall[:-1]
        / np.maximum(precision[:-1] + recall[:-1], 1e-15)
    )
    return float(thresholds[np.flatnonzero(f1 == f1.max())[-1]])


def select(results):
    best = max(m["average_precision"] for m in results.values())
    # Candidate order breaks near ties in favor of lower complexity.
    return next(
        k for k, m in results.items() if m["average_precision"] >= best - AP_TOLERANCE
    )
