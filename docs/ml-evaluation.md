# Offline evaluation, Milestone 3

## Reproduce from the repository root

Use Python 3.12 and the pinned environment in the README. The first command
runs the small configuration used in unit tests. The second explicitly spells
out the full recipe with a separate output directory. Training overwrites files on rerun.
Use only unused paths. The CLI default artifacts/ml may contain the original frozen model.

```powershell
if (!(Test-Path artifacts/smoke)) {
    .\.venv\Scripts\python.exe -m fraudstream.ml.train --size 3000 --accounts 150 --anomaly-rate 0.05 --output artifacts/smoke
} else { throw 'Choose a fresh output path' }
if (!(Test-Path artifacts/full-recipe)) {
    .\.venv\Scripts\python.exe -m fraudstream.ml.train --size 100000 --accounts 5000 --anomaly-rate 0.02 --seed 42 --start 2026-01-01T00:00:00Z --simulation-id offline-v1 --output artifacts/full-recipe
} else { throw 'Choose a fresh output path' }
```

## Generation and leakage controls

The unchanged simulator draws overlapping lognormal spending distributions
and sometimes changes preferred categories, channels and devices. The target
is Sample.anomalous. Frames exist in memory only. Separate simulation IDs use
the suffixes -train, -validation and -test. Sizes and populations use integer
70% and 15% floors with the remainder assigned to test. Each split must
contain both classes. Generation checks transaction uniqueness, disjoint
account sets and chronological boundaries.

| Split | Seed | UTC start on Jan 1 2026 | Accounts | Rows | Ordinary | Anomalous | Prevalence |
|---|---:|---|---:|---:|---:|---:|---:|
| Train | 42 | 00:00:00 | 3500 | 70000 | 68675 | 1325 | 1.893% |
| Validation | 43 | 01:56:40 | 750 | 15000 | 14693 | 307 | 2.047% |
| Test | 44 | 02:21:40 | 750 | 15000 | 14711 | 289 | 1.927% |

Training EDA covered 12 raw columns including the target. No missing values
or duplicate transaction IDs were found. Schema version, currency and country
were constant. Median ordinary spending was 115705 paise versus 266464 for
anomalies. The middle halves overlapped (54912.5–223325 vs 123051–524861).
See eda.json for types, counts and quantiles. Only training data informed
EDA and fitted preprocessing. The [feature contract](feature-contract.md)
excludes identities and temporal signals. No resampling was used.

## Validation selection

Prior dummy, L2 logistic regression (C=1, lbfgs, 500 iteration limit) and
random forest (60 trees, depth 8, minimum leaf 30, sqrt features) used seed
42. Both learned families tried no weights and balanced class weights.
Each pipeline was fitted once on training. Average precision (AP) is the
recall-increment-weighted mean of precision, distinct from trapezoidal PR area.
Within 0.0001 of best AP, prefer the first candidate in the table.

| Candidate at 0.5 | AP | ROC AUC | Precision | Recall | F1 | Accuracy | TN / FP / FN / TP |
|---|---:|---:|---:|---:|---:|---:|---|
| Dummy | .02047 | .50000 | 0 | 0 | 0 | .97953 | 14693 / 0 / 307 / 0 |
| Logistic | .09099 | .70941 | 0 | 0 | 0 | .97953 | 14693 / 0 / 307 / 0 |
| Forest | .07688 | .70868 | 0 | 0 | 0 | .97953 | 14693 / 0 / 307 / 0 |
| Logistic balanced | .08986 | .70737 | .03729 | .66775 | .07063 | .64033 | 9400 / 5293 / 102 / 205 |
| Forest balanced | .07578 | .70315 | .04801 | .48208 | .08732 | .79373 | 11758 / 2935 / 159 / 148 |

Unweighted logistic regression won on AP. The dummy achieved nearly 98%
accuracy by missing every anomaly. Precision is reported as zero when no
positives are predicted.

## Operating point and held-out evaluation

For logistic regression use score >= threshold. Maximize validation F1 across
distinct validation scores, choosing the largest cutoff on a tie.

| Cutoff | Precision | Recall | F1 | FP | FN | Predicted positive |
|---|---:|---:|---:|---:|---:|---:|
| .01 | .02639 | .82085 | .05113 | 9298 | 55 | 63.67% |
| .02 | .03929 | .65147 | .07412 | 4890 | 107 | 33.93% |
| .05 | .10012 | .26710 | .14565 | 737 | 225 | 5.46% |
| .07292862986252742 | .17761 | .14984 | .16254 | 213 | 261 | 1.73% |
| .10 | .24390 | .06515 | .10283 | 62 | 287 | .55% |
| .25, .50, .75 | 0 | 0 | 0 | 0 | 307 | 0% |

Lowering the cutoff to .05 caught 36 additional anomalies at the cost of
524 more false positives. The selected cutoff and pipeline were frozen before
test scoring, without refitting. Test AP was .05491, ROC AUC .70628, precision
.09717, recall .08304, F1 .08955 and accuracy .96747. The confusion matrix
in actual-by-predicted order (ordinary first) was [[14488, 223], [265, 24]].

Training and evaluation used only synthetic data. Test precision was 9.72%
and recall was 8.30% (TN=14488, FP=223, FN=265, TP=24).
Only 24 positives were retrieved. The validation optimum generalized poorly
to the new population. Rare positives, overlapping amounts and the absence
of account-relative context limit interpretation. This single split cannot
establish the cause of the gap. Scores are uncalibrated. No financial costs
are inferred. Performance on synthetic anomaly labels cannot establish
real-world fraud detection effectiveness.

## Local outputs

- training.png, curves.png, comparison.png and confusion.png show training
  distributions, validation PR and ROC, validation AP and final test errors.
- eda.json contains training summaries and split statistics. run.json records
  elapsed seconds, pipeline bytes and a reload check on validation predictions.
- pipeline.joblib contains the fitted transformer and classifier. metadata.json
  records configuration, hyperparameters, dependencies, generator source hash,
  schema, validation results, threshold, test scores and model SHA-256.
  metadata.sha256 covers the manifest. Load only trusted local files. Checksums
  detect accidental changes but cannot make untrusted Joblib safe.

## Versioning and compatibility

- **Recipe identity** uses the prefix `m3-` and 16 hex digits of SHA-256
  over the sorted training specification. Config, candidate hyperparameters,
  generator hash, dependencies and feature version participate automatically.
  Increment `RECIPE_VERSION` in ml/artifact.py for material logic changes not
  encoded there, including splitting, preprocessing, selection and cutoff rules.
- **Feature compatibility** uses `VERSION` in features/transaction.py. Bump it
  for changes in extraction, meaning, order, types, units or transforms. This
  changes the recipe ID too. Regenerate and evaluate after either revision.
- **Exact file identity** uses the full SHA-256 of pipeline.joblib. Runs of
  the same recipe need not have identical serialized bytes. The independent
  format version describes the artifact layout.

The loader checks the metadata digest, versions, ordered inputs, recipe ID,
cutoff and model digest before Joblib runs. It checks the fitted pipeline,
input order, classifier and binary classes before returning it. Each Predictor
loads once. The trainer compares reloaded validation scores using relative
tolerance 1e-12 and absolute tolerance 1e-15. The exposed ML cutoff has no
hybrid scoring semantics.

The measured recipe was `m3-3b6643912702b142`. Windows training through
reload took 8.23 seconds with a 1626-byte pipeline. Runtime and numerical
details can vary by host.
