from pathlib import Path

import pandas as pd

from fraudstream.common.events import TransactionEvent
from fraudstream.features.transaction import extract
from fraudstream.ml.artifact import load
from fraudstream.ml.evaluation import probabilities


class Predictor:
    """Use only with a trusted locally generated model directory."""

    def __init__(self, directory: Path | str):
        self._pipeline, metadata = load(Path(directory))
        self.model_version = metadata["model_version"]
        self.artifact_sha256 = metadata["sha256"]
        self.threshold = metadata["threshold"]

    def predict(self, event: TransactionEvent) -> float:
        return float(probabilities(self._pipeline, pd.DataFrame([extract(event)]))[0])
