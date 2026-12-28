# Educational scoring policy hybrid-v1

The consumer records the original uncalibrated synthetic anomaly score and
the model's cutoff. ML_THRESHOLD_MET means score >= cutoff, including equality.
Behavioral reasons describe separate rules. They cannot explain what the ML
model learned. No offline label is used at runtime.

## Default settings

Set these environment variables or edit .env, then restart all instances with
consistent settings. Strong thresholds must exceed ordinary thresholds.
Counts include earlier records only. See [history](feature-contract.md).

| Indicator | Evidence and inclusive ordinary threshold | Strong threshold |
|---|---|---|
| VELOCITY | Five-minute count >= RULES__VELOCITY (5) | RULES__STRONG_VELOCITY (10) |
| SPENDING | Current amount / prior mean >= RULES__SPEND_RATIO (3) | RULES__STRONG_SPEND_RATIO (6) |
| UNFAMILIAR_DEVICE | Current device absent from eligible history | Never by itself |

Spending and device checks require RULES__MIN_HISTORY (5) earlier events.
Below that minimum INSUFFICIENT_HISTORY is informational only. Velocity has
its own count requirement. A cold account may still have an independent ML
signal. Counts must be at least two and spending multipliers greater than one.

Each indicator includes observed evidence and a strong flag. BEHAVIOR_TRIGGERED
marks any indicator. STRONG_EVIDENCE marks any strong indicator. Multiple
ordinary rules alone remain ordinary. The feature snapshot stores the actual
parameters so configuration overrides are visible. Each assessment records
the model recipe and policy version. Its feature_snapshot.artifact_sha256
is the verified SHA-256 of the exact loaded pipeline bytes. This lets an
operator distinguish different serialized artifacts of the same recipe.

| Evidence | Rule score | ML negative | ML positive |
|---|---:|---|---|
| None | 0 | LOW | MEDIUM |
| Ordinary | 0.5 | MEDIUM | HIGH |
| Strong | 1 | HIGH | HIGH |

Final scores encode LOW as 0, MEDIUM as 0.5 and HIGH as 1. Both score
fields are ordinal. They provide neither calibrated probabilities nor a
fine-grained ordering. The service stores one alert for MEDIUM or HIGH.

These fictional policies have no banking validation. Compressed simulation
time can trigger velocity frequently. Alert volume does not measure fraud
prevalence or prove better classification. See the [frozen comparison](hybrid-evaluation.md)
for measured trade-offs on three fresh synthetic populations.
