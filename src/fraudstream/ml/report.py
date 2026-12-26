import json

import numpy as np
from matplotlib.figure import Figure
from sklearn.metrics import ConfusionMatrixDisplay, precision_recall_curve, roc_curve


def write(path, values):
    path.write_text(
        json.dumps(values, indent=2, sort_keys=True, allow_nan=False), encoding="utf8"
    )


def eda(frame, summary, out):
    raw = frame.drop(columns="log_amount_paise")
    amounts = raw.groupby("target").amount_minor.describe(
        percentiles=[0.25, 0.5, 0.75, 0.95]
    )
    write(
        out / "eda.json",
        dict(
            partitions=summary,
            training_shape=raw.shape,
            types=raw.dtypes.astype(str).to_dict(),
            missing=raw.isna().sum().to_dict(),
            duplicate_transactions=int(raw.transaction_id.duplicated().sum()),
            classes=raw.target.value_counts().to_dict(),
            amount_paise=amounts.T.to_dict(),
            categories=raw.merchant_category.value_counts().to_dict(),
            channels=raw.channel.value_counts().to_dict(),
            constants=raw.columns[raw.nunique() == 1].tolist(),
        ),
    )
    fig = Figure(figsize=(11, 7), layout="constrained")
    axes = fig.subplots(2, 2).flatten()
    for ax, col in zip(axes, ["target", "channel", "merchant_category"]):
        counts = raw[col].value_counts()
        ax.barh(counts.index.astype(str), counts, color="#176a80")
        ax.set(title=col.replace("_", " ").title(), xlabel="Training events")
    for label, group in raw.groupby("target"):
        axes[3].hist(
            np.log1p(group.amount_minor),
            bins=40,
            density=True,
            alpha=0.55,
            label=f"Target {label}",
        )
    axes[3].set(xlabel="log(1 + paise)", ylabel="Density", title="Spending by class")
    axes[3].legend()
    fig.savefig(out / "training.png", dpi=130)


def charts(out, y, predictions, results, test):
    fig = Figure(figsize=(12, 5), layout="constrained")
    pr, roc = fig.subplots(1, 2)
    for name, scores in predictions.items():
        p, r, _ = precision_recall_curve(y, scores)
        x, z, _ = roc_curve(y, scores)
        pr.step(r, p, where="post", label=name)
        roc.plot(x, z, label=name)
    pr.set(title="Validation precision–recall", xlabel="Recall", ylabel="Precision")
    roc.set(
        title="Validation ROC",
        xlabel="False positive rate",
        ylabel="True positive rate",
    )
    for ax in (pr, roc):
        ax.legend()
        ax.grid(alpha=0.2)
    fig.savefig(out / "curves.png", dpi=140)
    fig = Figure(figsize=(8, 4), layout="constrained")
    ax = fig.subplots()
    bars = ax.barh(
        list(results),
        [v["average_precision"] for v in results.values()],
        color="#176a80",
    )
    ax.bar_label(bars, fmt="%.5f")
    ax.margins(x=0.18)
    ax.set(title="Candidate comparison", xlabel="Validation average precision")
    fig.savefig(out / "comparison.png", dpi=140)
    fig = Figure(figsize=(5, 4), layout="constrained")
    ax = fig.subplots()
    ConfusionMatrixDisplay(np.array(test["confusion_matrix"])).plot(
        ax=ax, values_format="d", cmap="Blues", colorbar=False
    )
    ax.set_title(f"Test • threshold {test['threshold']:.6f}")
    fig.savefig(out / "confusion.png", dpi=140)
