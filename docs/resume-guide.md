# Presenting FraudStream

**Project description** — A local, event-driven platform for experimenting with simulated financial transactions. Kafka distributes account-keyed events. PostgreSQL stores behavior and decisions. A scikit-learn pipeline and explicit rules assign risk, and FastAPI exposes historical evidence.

Use only claims you can explain and verify. Describe your actual contribution. If you reviewed or reproduced an implementation, use those verbs. Reserve “designed” and “implemented” for work you personally did and understand. Use the [demo](demo-guide.md) and [experiment report](hybrid-evaluation.md) to prepare evidence.

## Role-specific bullets

Pick one or two that reflect your contribution.

### Data Engineering

- Reconciled 511 Kafka source records across three partitions and two consumers against 500 unique transactions, five replays and six dead letters in a local synthetic run.
- Verified PostgreSQL account-level serialization, historical window aggregates and replay-safe persistence using real Kafka and database integration tests.

### Data & AI

- Compared ML, behavioral rules and hybrid decisions on 9,000 unseen synthetic transactions across three independent populations.
- Quantified a recall trade-off with paired decisions. Hybrid identified 101 additional anomalies while flagging 6,543 additional ordinary transactions.

### Machine Learning Engineering

- Evaluated logistic regression and random forests using validation average precision, a validation-selected F1 cutoff and an independent held-out synthetic population.
- Verified shared training and inference features, versioned model metadata and serialized pipeline integrity. Traced stored decisions to the exact model digest.

### Backend Engineering

- Verified read-only FastAPI endpoints for risk evidence, cursor pagination, health checks and aggregate statistics against PostgreSQL.
- Tested transaction-ID deduplication, explicit Kafka offset commits and acknowledged dead-letter delivery in a suite of 193 unit and 43 integration tests.

## 30-second explanation

FraudStream explores what happens when a simulated payment is delivered twice or arrives late. Kafka distributes events by account. Each worker reads earlier activity, combines rules with a model estimate and stores the evidence in PostgreSQL. The API can explain that decision later. The most interesting result was that a policy could catch many more anomalies and still make the review queue much less useful.

## 60-second explanation

The system has two separate evaluation questions. First, can every source record be accounted for? In a local run, two consumers handled 511 records. Five were identical replays and six were permanent rejections. That left 500 unique transactions and 500 assessments. A worker commits the database transaction before its Kafka position. If it crashes in between, a replacement checks the existing effects before advancing.

Second, how useful are those decisions? On 9,000 new synthetic events, the hybrid policy caught 101 more anomalies than the ML threshold alone but produced 6,543 extra false positives. The replay clock compressed a population into five minutes, so velocity triggered on every transaction with enough history. That finding makes the simulator's timing assumptions part of the evaluation.

## Two-minute architecture walkthrough

Start at the producer. Each account has synthetic preferences. For a repeatable run, a seed controls the draws, a simulation identifier scopes account and transaction IDs, and a fixed start controls timestamps. The anomaly label stays offline. Kafka receives a validated transaction keyed by account ID.

The three source partitions let multiple consumers share the work. Each worker checks its assignment and validates the input. Invalid records go to a metadata-only dead-letter topic. The worker waits for delivery confirmation before acknowledging the source.

For a valid event, PostgreSQL reserves the transaction UUID. A matching replay must have consistent stored effects. A changed payload with the same ID is a conflict. For a new event the worker locks the account row and aggregates strictly earlier observed transactions. Equal timestamps cannot influence one another. Late records keep their own assessment without rewriting the past.

The model uses amount, category and channel. Rules examine velocity, spending relative to previous activity and device familiarity. PostgreSQL stores the assessment, thresholds, model digest, feature snapshot, reasons and any alert together. Then the worker commits the next Kafka offset. A crash in that gap can lead to replay, which is why duplicate verification matters.

Finally, FastAPI serves the saved explanation. The engineering evidence is the reconciliation of records and durable effects. The detection evidence is more modest. On the independent synthetic populations, the hybrid policy flagged three quarters of events with only 1.65% precision. A useful next experiment would vary arrival patterns on fresh data and measure the workload against a predefined review budget.

## Claims to avoid

- Prevented fraud, protected real customers or saved money.
- Achieved distributed exactly-once delivery, guaranteed availability or production throughput.
- Improved overall detection by citing recall alone or interpreting alert volume as fraud prevalence.
- Established calibrated probabilities, statistical significance or deployment readiness.
- Reproduced the original frozen experiment by training a different demonstration bundle.
