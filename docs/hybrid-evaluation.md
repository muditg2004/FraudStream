# Frozen hybrid evaluation and end-to-end validation

**Hybrid-v1 flagged 75.43% of events for 75.17% recall and 1.65% precision.**
Its F1 was 0.03229 and ROC-AUC was 0.49900. ML alone had higher precision,
F1, average precision and ROC-AUC. Hybrid found 101 additional anomalies
at the cost of 6,543 additional false positives. Compressed replay time
triggered velocity for every event with sufficient history. The simulator
does not explicitly generate anomaly-specific velocity bursts. These
synthetic results do not establish real-world fraud effectiveness.

## Question and protocol

Does combining the frozen model with the existing behavioral policy find more
simulator anomalies at an acceptable review burden? The target is the
generator's Sample.anomalous flag. No customer records, confirmed fraud
outcomes, loss estimates or real review capacity are available.

The plan was recorded before scoring in the local manifest. The three
populations each contain 3,000 events for 150 configured accounts at 0.02
anomaly probability. All starts follow the January 2026 training, validation
and test intervals. None of these populations was selected or regenerated
based on outcomes.

| Population | Simulation ID | Seed | UTC start |
| --- | --- | ---: | --- |
| A | m7-eval-a | 71 | 2027-01-01T00:00:00Z |
| B | m7-eval-b | 72 | 2027-01-02T00:00:00Z |
| C | m7-eval-c | 73 | 2027-01-03T00:00:00Z |

The trusted local model is `m3-3b6643912702b142`. Its pipeline SHA-256 is
`d6f997d2c80a0da5d53d97736cd7fc121e6d8b394a613f43253384997d750191`.
The [hybrid-v1 policy](scoring-policy.md) uses minimum history 5, ordinary
and strong velocity thresholds 5 and 10, and spending ratios 3 and 6.
No model, threshold, feature or rule was selected on the evaluation data.

The offline replay creates a new UUID-named PostgreSQL database from template0
after checking the dedicated Compose environment, port and volume. It verifies
the database identity, applies Alembic, checks revision 6e50888bd605 and
checks every application table for emptiness. It never truncates or drops a
database. The generator namespaces both transaction IDs and accounts by
simulation. The replay rejects collisions and non-increasing event times.

Only validated transaction events enter the production Processor. It uses the
original Predictor and [PostgreSQL history](feature-contract.md) with the
existing account lock and strict earlier-event predicate. Equal and future
event times cannot contribute. Each event commits before the next. Labels
stay offline until all scoring finishes. Transaction and assessment ID sets
must match the unique label keys exactly. The replay also checks each stored
model identity, checksum, policy, rules, threshold and threshold decision.
The local decisions file contains labels for analysis. Kafka and production
tables receive no labels.

## Operating points and metrics

| Method | Ranking score | Positive decision |
| --- | --- | --- |
| ML | ml_probability | >= 0.07292862986252742 |
| Rules | rule_score | > 0 |
| Hybrid | final_risk_score | MEDIUM or HIGH |
| High | final_risk_score | HIGH only, predefined secondary point |

All four use the same rows. Hybrid and High share a ranking. Policy scores
take only 0, 0.5 and 1, producing many ties. They are ordinal. The ML
estimate is uncalibrated. Average precision (AP) sums precision weighted
by recall increments at score thresholds. It differs from trapezoidal area
under a PR curve. ROC-AUC gives half credit to tied positive/negative pairs.
AP and ROC-AUC use the ranking scores, never the thresholded predictions.

Precision = TP / (TP + FP), recall = TP / (TP + FN), F1 = 2TP / (2TP + FP + FN).
FPR = FP / (FP + TN), specificity = TN / (FP + TN), accuracy = (TP + TN) / N.
The flagged fraction is (TP + FP) / N. A zero denominator gives null.
Both ranking metrics are null for a one-class cohort. The prevalence and
always-negative accuracy are reference points. Pooled metrics use all rows
directly. No significance test was performed.

## Observed results

| Set | N | Ordinary | Anomalies | Prevalence | Always-negative accuracy |
|---|---:|---:|---:|---:|---:|
| A | 3000 | 2947 | 53 | 1.77% | 98.23% |
| B | 3000 | 2951 | 49 | 1.63% | 98.37% |
| C | 3000 | 2953 | 47 | 1.57% | 98.43% |
| All | 9000 | 8851 | 149 | 1.66% | 98.34% |

### Confusion matrices and workload

Actual classes are rows and predicted classes are columns, ordinary first. Each matrix is [[TN, FP], [FN, TP]].

| Set | Method | TN | FP | FN | TP | Flagged | Rate |
|---|---|---:|---:|---:|---:|---:|---:|
| A | ML | 2901 | 46 | 50 | 3 | 49 | 1.63% |
| A | Rules | 737 | 2210 | 13 | 40 | 2250 | 75.00% |
| A | Hybrid | 722 | 2225 | 13 | 40 | 2265 | 75.50% |
| A | High | 1466 | 1481 | 24 | 29 | 1510 | 50.33% |
| B | ML | 2911 | 40 | 45 | 4 | 44 | 1.47% |
| B | Rules | 736 | 2215 | 14 | 35 | 2250 | 75.00% |
| B | Hybrid | 727 | 2224 | 13 | 36 | 2260 | 75.33% |
| B | High | 1464 | 1487 | 24 | 25 | 1512 | 50.40% |
| C | ML | 2905 | 48 | 43 | 4 | 52 | 1.73% |
| C | Rules | 739 | 2214 | 11 | 36 | 2250 | 75.00% |
| C | Hybrid | 725 | 2228 | 11 | 36 | 2264 | 75.47% |
| C | High | 1458 | 1495 | 26 | 21 | 1516 | 50.53% |
| All | ML | 8717 | 134 | 138 | 11 | 145 | 1.61% |
| All | Rules | 2212 | 6639 | 38 | 111 | 6750 | 75.00% |
| All | Hybrid | 2174 | 6677 | 37 | 112 | 6789 | 75.43% |
| All | High | 4388 | 4463 | 74 | 75 | 4538 | 50.42% |

### Detection and ranking

| Set | Method | Precision | Recall | F1 | Accuracy | FPR | Specificity | AP | ROC-AUC |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|
| A | ML | 0.06122 | 0.05660 | 0.05882 | 0.96800 | 0.01561 | 0.98439 | 0.06146 | 0.70945 |
| A | Rules | 0.01778 | 0.75472 | 0.03474 | 0.25900 | 0.74992 | 0.25008 | 0.01858 | 0.51882 |
| A | Hybrid | 0.01766 | 0.75472 | 0.03451 | 0.25400 | 0.75501 | 0.24499 | 0.01851 | 0.51677 |
| A | High | 0.01921 | 0.54717 | 0.03711 | 0.49833 | 0.50254 | 0.49746 | 0.01851 | 0.51677 |
| B | ML | 0.09091 | 0.08163 | 0.08602 | 0.97167 | 0.01355 | 0.98645 | 0.07202 | 0.74657 |
| B | Rules | 0.01556 | 0.71429 | 0.03045 | 0.25700 | 0.75059 | 0.24941 | 0.01596 | 0.48619 |
| B | Hybrid | 0.01593 | 0.73469 | 0.03118 | 0.25433 | 0.75364 | 0.24636 | 0.01635 | 0.49768 |
| B | High | 0.01653 | 0.51020 | 0.03203 | 0.49633 | 0.50390 | 0.49610 | 0.01635 | 0.49768 |
| C | ML | 0.07692 | 0.08511 | 0.08081 | 0.96967 | 0.01625 | 0.98375 | 0.05004 | 0.73861 |
| C | Rules | 0.01600 | 0.76596 | 0.03135 | 0.25833 | 0.74975 | 0.25025 | 0.01477 | 0.47503 |
| C | Hybrid | 0.01590 | 0.76596 | 0.03116 | 0.25367 | 0.75449 | 0.24551 | 0.01493 | 0.48040 |
| C | High | 0.01385 | 0.44681 | 0.02687 | 0.49300 | 0.50626 | 0.49374 | 0.01493 | 0.48040 |
| All | ML | 0.07586 | 0.07383 | 0.07483 | 0.96978 | 0.01514 | 0.98486 | 0.05380 | 0.72989 |
| All | Rules | 0.01644 | 0.74497 | 0.03218 | 0.25811 | 0.75008 | 0.24992 | 0.01634 | 0.49425 |
| All | Hybrid | 0.01650 | 0.75168 | 0.03229 | 0.25400 | 0.75438 | 0.24562 | 0.01653 | 0.49900 |
| All | High | 0.01653 | 0.50336 | 0.03200 | 0.49589 | 0.50424 | 0.49576 | 0.01653 | 0.49900 |

### Paired decisions across all rows

Each cell shows ordinary / anomalous counts. Left and right refer to the listed order. Each row accounts for both classes in full.

| Pair | Left only | Right only | Both | Neither |
|---|---:|---:|---:|---:|
| ML vs Rules | 38 / 1 | 6543 / 101 | 96 / 10 | 2174 / 37 |
| ML vs Hybrid | 0 / 0 | 6543 / 101 | 134 / 11 | 2174 / 37 |
| ML vs High | 38 / 1 | 4367 / 65 | 96 / 10 | 4350 / 73 |
| Rules vs Hybrid | 0 / 0 | 38 / 1 | 6639 / 111 | 2174 / 37 |
| Rules vs High | 2176 / 36 | 0 / 0 | 4463 / 75 | 2212 / 38 |
| Hybrid vs High | 2214 / 37 | 0 / 0 | 4463 / 75 | 2174 / 37 |

### Pooled reasons

One transaction can contribute to several rows. Class percentages use all records of that class as the denominator. Insufficient history is context, not a positive signal.

| Reason | Total | All | Ordinary | Ordinary rate | Anomalous | Anomalous rate |
|---|---:|---:|---:|---:|---:|---:|
| VELOCITY | 6750 | 75.00% | 6639 | 75.01% | 111 | 74.50% |
| SPENDING | 300 | 3.33% | 277 | 3.13% | 23 | 15.44% |
| UNFAMILIAR_DEVICE | 193 | 2.14% | 186 | 2.10% | 7 | 4.70% |
| BEHAVIOR_TRIGGERED | 6750 | 75.00% | 6639 | 75.01% | 111 | 74.50% |
| STRONG_EVIDENCE | 4515 | 50.17% | 4442 | 50.19% | 73 | 48.99% |
| ML_THRESHOLD_MET | 145 | 1.61% | 134 | 1.51% | 11 | 7.38% |
| INSUFFICIENT_HISTORY | 2250 | 25.00% | 2212 | 24.99% | 38 | 25.50% |

### Cold start and sufficient history

Each cell shows ordinary / anomalous counts. Method columns count flagged records only. Cold means fewer than five eligible prior events.

| Stratum | Population | ML | Rules | Hybrid | High |
|---|---:|---:|---:|---:|---:|
| cold | 2212 / 38 | 38 / 1 | 0 / 0 | 38 / 1 | 0 / 0 |
| established | 6639 / 111 | 96 / 10 | 6639 / 111 | 6639 / 111 | 4463 / 75 |


## What changed on the same records?

**Hybrid raised recall but substantially reduced precision and F1 versus ML.**
It retained all 11 ML detections and found 101 more anomalies while adding
6,543 ordinary flags. Recall rose from 7.38% to 75.17%, precision fell from
7.59% to 1.65% and F1 fell from 0.07483 to 0.03229. Of 6,789 hybrid alerts,
6,677 were ordinary. Flagging three quarters of the stream at roughly the
base anomaly rate offers little triage value. No staffing or financial
assumptions are available to set an acceptable capacity.

Against rules alone, adding ML found one additional anomaly and flagged
38 more ordinary events. The extra detection occurred only in B. The
pooled precision and F1 gains over rules were tiny. A and C had unchanged
recall and slightly lower precision than rules. Hybrid recall ranged from
73.47% to 76.60% across cohorts. Its ROC-AUC varied from 0.48040 to 0.51677.
ML had higher AP in every cohort but missed 138 anomalies overall.
The always-negative classifier would achieve 98.34% accuracy and detect
nothing. Accuracy alone rewards this imbalance.

HIGH-only removed 2,214 ordinary flags and lost 37 true detections versus
the full hybrid policy. It still flagged 50.42% of events. Its precision
was 1.65%, almost identical to pooled prevalence (1.66%). HIGH-only recall
ranged from 44.68% to 54.72%. The secondary point changes workload, not
the ordering of scores.

## Why velocity dominated

At 100 ms per event the full interval in each cohort was 299.9 simulated
seconds. Every eligible prior event was still inside the five-minute window.
Each of 450 distinct accounts reached at least five observations. Exactly
2,250 events were cold and 6,750 had sufficient history. Every event with sufficient
history crossed the velocity threshold, including 6,639 ordinary
transactions. Hybrid flagged just one of 38 cold anomalies and every one
of the 111 subsequent anomalies. Its apparent recall largely reflects how
many transactions arrive after each account's fifth event.

Velocity affected 75.01% of ordinary events and 74.50% of anomalies.
Spending evidence was more frequent for anomalies (15.44% versus 3.13%),
but spending and unfamiliar-device evidence both require sufficient history.
Neither could add a positive beyond velocity in these cohorts. Strong
evidence and ML agreement can still affect severity. The ordinal scores
compress the ranking and tie many ordinary and anomalous events.

The generator samples an account and then draws an anomaly independently.
It shifts lognormal amounts and changes the chance of departures from
usual channel, category and device preferences. Amounts overlap, novelty
can occur on ordinary events, and labels do not specifically induce bursts.
The simulator is not calibrated to customer behavior. Different population
sizes or arrival densities could change this result substantially. A future
experiment could predefine more realistic interarrival times and labeled
bursts on fresh populations. Neither was implemented or tuned here.

## Relation to Milestone 3

The [original held-out evaluation](ml-evaluation.md) had 289 anomalies in
15,000 events (1.93%). ML achieved AP 0.05491, ROC-AUC 0.70628, precision
9.72%, recall 8.30% and F1 0.08955. The same frozen model here achieved
0.05380, 0.72989, 7.59%, 7.38% and 0.07483 respectively. The populations,
prevalence and sample sizes differ. This cross-dataset comparison cannot
attribute changes to architecture. The paired comparisons above use the
same records and are descriptive, with no claim of statistical significance
or real-world fraud effectiveness.

## Local timing and verification

Replay took 834.953 s for 9,000 events (10.78 events/s). This measures
generation through sequential PostgreSQL processing and assessment
reconciliation, excluding setup, output serialization and plotting.
Report generation through plotting took 2.953 s separately. The run used
Windows 11, Intel Core i5-12450H, Python 3.12.14, scikit-learn 1.7.2,
PostgreSQL 17.12 and Docker Engine 29.9.3 (12 logical CPUs and about
7.6 GiB available to Docker). Docker builds, tests and stream validation
overlapped portions of the run. These numbers describe this local execution.

Independent verification reread all 9,000 assessment rows, checked snapshot,
reason and alert consistency, and recomputed confusion matrices, AP and
ROC-AUC using score groups with tied ranks. The database contained 2,211 LOW,
2,251 MEDIUM and 4,538 HIGH assessments. All paired counts reconciled.

## Separate live pipeline validation

A clean fsm7lab application database and fresh topics were used independently
of the offline replay database. Two real Kafka consumers shared the default
group, owning partitions [0, 1] and [2]. Input used seed 74, m7-stream,
50 accounts, probability 0.02 and start 2027-01-04T00:00:00Z. The validator
wrote an offline expected-ID and source-kind manifest before sending.
The production Kafka producer configuration delivered 511 distinct source
coordinates with 511 successful callbacks. There were 500 new valid events,
5 identical replays, a conflicting ID and 5 schema errors (three NUL IDs,
an unsupported schema version and a string amount). The final event was valid.

The two consumers confirmed 270 and 241 source commits, 262 and 238 new
transactions, 2 and 3 duplicates and 138 and 115 alerts. There were no commit,
processing or DLQ failures. All six DLQ messages matched source coordinates,
payload checksums and reason codes. Broker next offsets and high watermarks
were both [98, 172, 241], zero lag. The complete source accounting is
500 + 5 + 6 = 511. No replay created an additional assessment or alert.

SQL and HTTP agreed on 500 transactions, 500 assessments, 50 accounts,
zero late events, 247 LOW, 196 MEDIUM, 57 HIGH and 253 alerts (50.6%).
The validator checked the full unique ID set, prior counts, account maxima,
alert membership and reasons, frozen provenance and example details for
all levels. For example, transaction 8c358545-ae24-5f44-acab-bb41faf9bbd3
had 10 prior events in five minutes, strong velocity evidence and a HIGH
decision even though its model estimate was about 0.04112, below threshold.
The transaction and alert routes agreed. This separate run verifies system
behavior and contributes no labels or records to the performance comparison.

With services ready and partitions assigned, first enqueue through producer
flush took 0.579 s (882.56 acknowledgments/s). First enqueue to observation
of committed positions at all log ends took 9.485 s (53.87 source records/s,
including publication, duplicate checks, rejections and polling delay).
First enqueue through SQL, DLQ and HTTP verification took 9.844 s.
These are wall-clock observations with concurrent offline work. They exclude
startup and input preparation. The 500 generated events span 49.9 simulated
seconds. These timings do not measure peak capacity, per-request latency
or high availability.

## Reproduction in PowerShell

A fresh clone excludes the original model. Following the [training recipe](ml-evaluation.md)
can reproduce the recipe identity, but the serialized Joblib file may have a
different SHA-256. The frozen replay and stream checks require the exact
trusted original bundle, including its metadata. Restore that bundle into
an empty artifacts/ml before running these commands. A new binary with a
different checksum cannot reproduce this exact run.

Use a checkout with the README dependencies, local .env, default settings
and trusted original artifacts/ml. Use Docker Desktop locally with free
ports 5432, 9092 and 8000 and a role that can create databases. Use an
unused fsm7lab project for the stream run. Keep existing data volumes.
The stream validator checks the project Kafka volume, requires two running consumer containers and expects empty topics and tables. The replay always
creates a fresh evaluation database and refuses an existing output directory.
For later offline runs choose another fresh artifacts subdirectory and pass
it to both commands. Treat Joblib as trusted code. A checksum alone does
not authenticate a model.

```powershell
$env:COMPOSE_PROJECT_NAME = 'fsm7lab'
$env:MODEL_DIR = './artifacts/ml'
$py = '.\.venv\Scripts\python.exe'
docker compose up -d --wait postgres kafka
docker compose run --rm topics
& .\.venv\Scripts\alembic.exe upgrade head
docker compose build producer consumer api
& $py -m fraudstream.ml.hybrid_evaluation --model-dir artifacts/ml --output artifacts/hybrid-evaluation
& $py -m fraudstream.ml.hybrid_report --output artifacts/hybrid-evaluation
docker compose up -d --scale consumer=2 consumer api
& $py scripts/validate_stream.py
docker compose exec -T kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server kafka:29092 --describe --group fraud-detector-v1
docker compose stop consumer api
docker compose logs --tail 4 consumer
docker compose --profile app --profile detect --profile stream down
Remove-Item Env:COMPOSE_PROJECT_NAME
```

Wait for API readiness and both consumers before validation. Run the full
evaluation outside CI. The unit tests use small hand-checked cases. A real
PostgreSQL test runs a 36-row replay twice with a temporary trusted fixture
model and clean history. It compares decisions and metrics, excluding
generated alert IDs, processing timestamps and run timings. Only raw model
probabilities and their reason copies use the existing relative 1e-12 and
absolute 1e-15 tolerances for parallel floating-point aggregation.

Local outputs under artifacts/hybrid-evaluation include manifest.json,
timing.json and decisions.json. The report subdirectory contains metrics.json
(including each cohort, all paired counts and history strata), methods.csv,
reasons.csv, confusion.png, curves.png, alert-rate.png and duration.json.
The stream manifest, delivery coordinates, selected API details and results
are under artifacts/m7-stream. Generated files are ignored by Git.
