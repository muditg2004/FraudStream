# Transaction features v1

Both dataset generation and Predictor call `fraudstream.features.transaction.extract`
on a validated TransactionEvent. The result is an insertion-ordered mapping.
The pipeline takes a pandas DataFrame with exactly these columns in order.

| Position | Name | Type | Derivation |
|---|---|---|---|
| 1 | log_amount_paise | float64 | Natural log of 1 plus positive integer INR paise |
| 2 | merchant_category | string | electronics, groceries, travel, dining, other |
| 3 | channel | string | online, pos, atm |

Log compression reduces the influence of the long upper spending tail.
Only logistic regression standardizes this number. Each candidate uses
training-fitted one-hot encoding. A supported category absent during fitting
maps to zeros in its group. The event contract rejects missing, null or
unsupported input values before extraction. There is no imputation.

IDs, device, merchant identity, labels, simulation parameters and seeds are
excluded. Currency, country and schema version are constants. Time tracks
replay order without a meaningful temporal anomaly pattern. No history or
future observation enters a score. Change VERSION when the ordered contract
or transformations change and regenerate artifacts.

```python
from fraudstream.detection.inference import Predictor
from fraudstream.common.events import TransactionEvent

predictor = Predictor("artifacts/ml")  # trusted local output only
def score(payload: bytes):
    event = TransactionEvent.model_validate_json(payload)
    return predictor.predict(event), predictor.model_version, predictor.threshold
```

The positive class is synthetic anomaly (1). Scores must be finite within
[0, 1]. The standalone ML cutoff is separate from any future risk policy.
