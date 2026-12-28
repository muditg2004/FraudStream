import pytest
from sqlalchemy.orm import sessionmaker

from fraudstream.consumer.service import Processor
from fraudstream.detection.inference import Predictor
from fraudstream.ml.data import Config
from fraudstream.ml.hybrid_evaluation import PLAN, RULES, replay
from fraudstream.ml.hybrid_report import summarize
from fraudstream.ml.train import train

pytestmark = pytest.mark.integration


def test_repeatable(database, tmp_path):
    train(Config(size=3000, accounts=150, anomaly_rate=0.05), tmp_path)

    def run():
        model = Predictor(tmp_path)
        with database.connect() as conn:
            # Commit each Processor savepoint, then roll back this fixture's outer transaction.
            conn.begin()
            factory = sessionmaker(bind=conn, join_transaction_mode="create_savepoint")
            rows = replay(Processor(factory, model, RULES), PLAN, 12)
            return rows, summarize(rows, model.threshold)

    first, second = run(), run()
    assert len(first[0]) == 36
    assert first[1] == second[1]
    # Parallel tree aggregation in temporary models can vary at machine precision.
    # Use the existing inference tolerance only for the raw probability and its copy.
    for left, right in zip(first[0], second[0], strict=True):
        assert left.pop("ml") == pytest.approx(right.pop("ml"), rel=1e-12, abs=1e-15)
        for a, b in zip(left["reasons"], right["reasons"], strict=True):
            if a["code"] == "ML_THRESHOLD_MET":
                assert a.pop("score") == pytest.approx(
                    b.pop("score"), rel=1e-12, abs=1e-15
                )
        assert left == right
