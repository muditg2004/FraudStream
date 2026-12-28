"""Summarize a completed frozen replay without touching PostgreSQL or the model."""

import argparse
import csv
import json
from itertools import combinations
from pathlib import Path
from time import monotonic

import numpy as np
from sklearn.metrics import (
    average_precision_score,
    confusion_matrix,
    precision_recall_curve,
    roc_auc_score,
    roc_curve,
)

from fraudstream.ml.hybrid_evaluation import PLAN, RULES, SIZE, THRESHOLD, save


def ratio(a, b):
    return int(a) / int(b) if b else None


def metrics(y, positive, scores):
    tn, fp, fn, tp = map(int, confusion_matrix(y, positive, labels=[0, 1]).ravel())
    rank = bool((tp + fn) and (tn + fp))
    return dict(
        tn=tn,
        fp=fp,
        fn=fn,
        tp=tp,
        predicted=tp + fp,
        alert_rate=ratio(tp + fp, len(y)),
        precision=ratio(tp, tp + fp),
        recall=ratio(tp, tp + fn),
        f1=ratio(2 * tp, 2 * tp + fp + fn),
        accuracy=ratio(tp + tn, len(y)),
        fpr=ratio(fp, fp + tn),
        specificity=ratio(tn, fp + tn),
        ap=float(average_precision_score(y, scores)) if rank else None,
        roc_auc=float(roc_auc_score(y, scores)) if rank else None,
    )


def signals(rows, threshold):
    y = np.array([r["target"] for r in rows], dtype=bool)
    scores = {
        name: np.array([r[name] for r in rows]) for name in ("ml", "rule", "hybrid")
    }
    scores["high"] = scores["hybrid"]
    pred = dict(
        ml=scores["ml"] >= threshold,
        rule=scores["rule"] > 0,
        hybrid=np.array([r["level"] in ("MEDIUM", "HIGH") for r in rows]),
        high=np.array([r["level"] == "HIGH" for r in rows]),
    )
    if any(
        r["snapshot"]["ml_threshold"] != threshold or r["snapshot"]["ml_positive"] != p
        for r, p in zip(rows, pred["ml"], strict=True)
    ):
        raise ValueError("ML decision mismatch")
    return y, scores, pred


def summarize(rows, threshold=THRESHOLD):
    if not rows or len({r["id"] for r in rows}) != len(rows):
        raise ValueError("Expected nonempty unique results")
    y, scores, pred = signals(rows, threshold)

    def classes(mask):
        return [int((mask & ~y).sum()), int((mask & y).sum())]

    pairs = {}
    for a, b in combinations(pred, 2):
        left, right = pred[a], pred[b]
        pairs[a + "/" + b] = dict(
            left=classes(left & ~right),
            right=classes(right & ~left),
            both=classes(left & right),
            neither=classes(~left & ~right),
        )
    reason = {}
    for code in (
        "VELOCITY",
        "SPENDING",
        "UNFAMILIAR_DEVICE",
        "BEHAVIOR_TRIGGERED",
        "STRONG_EVIDENCE",
        "ML_THRESHOLD_MET",
        "INSUFFICIENT_HISTORY",
    ):
        mask = np.array([any(x["code"] == code for x in r["reasons"]) for r in rows])
        normal, anomaly = classes(mask)
        reason[code] = dict(
            count=normal + anomaly,
            rate=ratio(mask.sum(), len(y)),
            ordinary=normal,
            anomalous=anomaly,
            ordinary_rate=ratio(normal, (~y).sum()),
            anomalous_rate=ratio(anomaly, y.sum()),
        )
    cold = np.array(
        [
            r["snapshot"]["prior_count"] < r["snapshot"]["rules"]["min_history"]
            for r in rows
        ]
    )
    history = {}
    for name, mask in [("cold", cold), ("established", ~cold)]:
        history[name] = {
            "population": classes(mask),
            **{k: classes(mask & p) for k, p in pred.items()},
        }
    return dict(
        n=len(y),
        anomalies=int(y.sum()),
        prevalence=ratio(y.sum(), len(y)),
        negative_accuracy=ratio((~y).sum(), len(y)),
        methods={k: metrics(y, p, scores[k]) for k, p in pred.items()},
        pairs=pairs,
        reasons=reason,
        history=history,
    )


def plots(out, rows, results):
    import matplotlib

    matplotlib.use("Agg")
    from matplotlib import pyplot as plt
    from sklearn.metrics import ConfusionMatrixDisplay

    y, scores, pred = signals(rows, THRESHOLD)
    methods = results["methods"]
    fig, axes = plt.subplots(2, 2, figsize=(9, 8), layout="constrained")
    for ax, (name, p) in zip(axes.flat, pred.items(), strict=True):
        ConfusionMatrixDisplay.from_predictions(
            y,
            p,
            labels=[False, True],
            display_labels=["Ordinary", "Anomaly"],
            ax=ax,
            colorbar=False,
            cmap="Blues",
            values_format="d",
        )
        ax.set_title(name.upper())
    fig.savefig(out / "confusion.png", dpi=150)
    plt.close(fig)
    fig, ax = plt.subplots(figsize=(8, 4), layout="constrained")
    bars = ax.barh(
        list(methods),
        [m["alert_rate"] * 100 for m in methods.values()],
        color=["#286788", "#cd642b", "#156d59", "#675291"],
    )
    ax.bar_label(bars, fmt="%.2f%%", padding=4)
    ax.set(xlabel="Flagged records (%)", title="Pooled alert burden", xlim=(0, 100))
    fig.savefig(out / "alert-rate.png", dpi=150)
    plt.close(fig)
    if len(set(y)) < 2:
        return
    fig, (pr, roc) = plt.subplots(1, 2, figsize=(12, 5), layout="constrained")
    for name in ("ml", "rule", "hybrid"):
        s = scores[name]
        precision, recall, _ = precision_recall_curve(y, s)
        fpr, tpr, _ = roc_curve(y, s)
        pr.step(recall, precision, where="post", label=name)
        roc.plot(fpr, tpr, label=name)
    pr.axhline(results["prevalence"], ls=":", color="gray")
    roc.plot([0, 1], [0, 1], ":", color="gray")
    pr.set(xlabel="Recall", ylabel="Precision", title="Precision–recall")
    roc.set(xlabel="False-positive rate", ylabel="Recall", title="ROC")
    for ax in (pr, roc):
        ax.legend()
    fig.savefig(out / "curves.png", dpi=150)
    plt.close(fig)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--output", type=Path, default=Path("artifacts/hybrid-evaluation")
    )
    root = parser.parse_args().output.resolve()
    if not root.is_relative_to(Path("artifacts").resolve()) or root.is_relative_to(
        Path("artifacts/ml").resolve()
    ):
        parser.error("Invalid evaluation directory")
    start = monotonic()
    rows = json.loads((root / "decisions.json").read_text(encoding="utf8"))
    groups = {
        p.simulation_id: [r for r in rows if r["group"] == p.simulation_id]
        for p in PLAN
    }
    if (
        len(rows) != SIZE * len(PLAN)
        or any(len(g) != SIZE for g in groups.values())
        or any(
            r["snapshot"]["rules"] != RULES.model_dump()
            or type(r["target"]) is not bool
            for r in rows
        )
    ):
        raise ValueError("Unexpected population or rule configuration")
    reports = {k: summarize(g) for k, g in {**groups, "pooled": rows}.items()}
    out = root / "report"
    out.mkdir(exist_ok=False)
    save(out / "metrics.json", reports)
    for name in ("methods", "reasons"):
        data = reports["pooled"][name]
        with (out / (name + ".csv")).open("x", newline="", encoding="utf8") as f:
            writer = csv.writer(f)
            writer.writerow(["name", *next(iter(data.values()))])
            for k, m in data.items():
                writer.writerow([k, *m.values()])
    plots(out, rows, reports["pooled"])
    save(out / "duration.json", dict(report_seconds=monotonic() - start))


if __name__ == "__main__":
    main()
