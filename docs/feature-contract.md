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
[0, 1]. The ML cutoff supplies one signal to [hybrid-v1](scoring-policy.md).

## Observed account history

These separate rule inputs never enter the v1 ML vector. For incoming UTC
instant t, the SQL aggregate filters to this account, a different transaction
ID and event_time < t. Equal and later events cannot enter the baseline.

| Snapshot field | Definition |
|---|---|
| prior_count | All qualifying events |
| count_5m | Count in [t − 5 minutes, t) |
| count_1h | Count in [t − 1 hour, t) |
| amount_1h_minor | Sum of paise in that hour |
| mean_minor | All prior paise divided by prior_count |
| amount_ratio | Current paise × prior_count divided by all prior paise |
| device_seen | Any qualifying transaction with the current device |
| late_event | t strictly below the locked maximum observed before processing |

Lateness uses the observed maximum independently of baseline eligibility.
With no earlier history, counts and sum are zero. Mean, ratio and device
familiarity are null. Monetary sums are exact integers. Mean and ratio use
Decimal arithmetic and serialize as decimal strings in JSONB. The snapshot
also records rule parameters, ML threshold, ML signal and artifact_sha256. Earlier assessments
are never revised when an out-of-order observation arrives.
