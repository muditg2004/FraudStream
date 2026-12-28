# FraudStream

[![FraudStream CI on dev](https://github.com/muditg2004/FraudStream/actions/workflows/ci.yml/badge.svg?branch=dev)](https://github.com/muditg2004/FraudStream/actions/workflows/ci.yml?query=branch%3Adev)

An event-driven financial fraud detection experimentation platform that combines Kafka-based transaction streaming, stateful behavioral features, machine learning inference, reliable event processing and explainable historical risk assessments.

**Educational project • simulated transactions only.** Follow a transaction from Kafka to a stored decision, replay it, then inspect exactly which rules fired. The evaluation shows why catching more anomalies can make a review queue less useful.

[Demo walkthrough](docs/demo-guide.md) · [Architecture](docs/architecture.md) · [Results](docs/hybrid-evaluation.md) · [Troubleshooting](docs/troubleshooting.md)

## How it works

```mermaid
flowchart LR
    P[Synthetic producer] -->|account_id key| K[transactions.v1]
    K --> C[Consumer group]
    M[Trusted local pipeline] --> C
    C -->|history and atomic writes| D[(PostgreSQL)]
    C -->|permanent rejections| Q[transactions.dlq.v1]
    A[FastAPI] -->|read committed decisions| D
    U[Reviewer] -->|GET| A
```

- Generate live UTC events or repeat a seeded simulation. Offline labels stay out of the stream.
- Serialize account updates in PostgreSQL. Combine spending, device and velocity evidence with a transaction-level ML estimate.
- Store the decision, historical snapshot, model identity and optional alert together. Read them later without rerunning inference.
- Commit explicit Kafka positions after durable processing, verified duplicate handling or confirmed dead-letter delivery.

**Stack** · Python 3.12, Pydantic, confluent-kafka, Kafka 4.1.1 (KRaft), PostgreSQL 17.12, SQLAlchemy, Psycopg, Alembic, pandas, scikit-learn, FastAPI, Uvicorn, Docker Compose, pytest, Ruff and GitHub Actions.

## Quick start in PowerShell

Use a fresh checkout, uv, Python 3.12 and Docker Desktop with Linux containers and Compose v2. Free loopback ports 5432, 9092 and 8000. Run from the repository root in one shell with no inherited project settings. Stop on any command failure. Save the printed project name and keep the local .env for later restarts.

### Prepare the environment and migrate

```powershell
$env:COMPOSE_PROJECT_NAME = 'fs' + [guid]::NewGuid().ToString('N').Substring(0,10)
$env:COMPOSE_PROJECT_NAME
$env:MODEL_DIR = './artifacts/demo'
$py = '.\.venv\Scripts\python.exe'
uv venv --python 3.12
uv pip install -c constraints.txt -e ".[dev]"
if ($LASTEXITCODE) {throw 'Installation failed'}
if (!(Test-Path .env)) {
    (Get-Content .env.example).Replace('replace-with-local-password',[guid]::NewGuid().ToString('N')) | Set-Content .env -Encoding ascii
}
docker compose --profile app --profile stream --profile detect config --quiet
docker compose up -d --wait postgres kafka
docker compose run --rm topics
.\.venv\Scripts\alembic.exe upgrade head
.\.venv\Scripts\alembic.exe check
```

### Train a small local model and start two consumers and the API

```powershell
if (Test-Path './artifacts/demo') {
    throw 'Demo directory already exists. Reuse a trusted bundle or choose a fresh checkout.'
} else {
    & $py -m fraudstream.ml.train --size 3000 --accounts 150 --anomaly-rate 0.05 --output ./artifacts/demo
    if ($LASTEXITCODE) {throw 'Training failed'}
}
docker compose build api consumer producer
docker compose up -d --scale consumer=2 consumer api
```

This creates a separate demonstration bundle. Use only trusted Joblib files. See [full training and validation](docs/ml-evaluation.md) for the original 100,000-row recipe.

### Publish one deterministic batch

```powershell
$batch = @('--count','100','--accounts','8','--seed','84','--simulation-id','review8','--start','2027-02-01T00:00:00Z','--tps','50')
& $py -m fraudstream.producer @batch
docker compose exec -T kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server kafka:29092 --describe --group fraud-detector-v1
```

Wait for all three partitions to show zero lag and numeric committed offsets. Repeat only the group query while waiting. Omit `--start` and `--simulation-id` for a fresh live population.

### Inspect the results

Open [Swagger UI](http://127.0.0.1:8000/docs) or run these GET requests.

```powershell
$base = 'http://127.0.0.1:8000'
Invoke-RestMethod "$base/health/live" | ConvertTo-Json -Depth 5
Invoke-RestMethod "$base/health/ready" | ConvertTo-Json -Depth 5
Invoke-RestMethod "$base/api/v1/stats" | ConvertTo-Json -Depth 5
$page = Invoke-RestMethod "$base/api/v1/transactions?limit=3"
$page.items | Format-Table transaction_id,risk_level,amount_minor
Invoke-RestMethod "$base/api/v1/alerts?risk_level=HIGH&limit=3" | ConvertTo-Json -Depth 5
```

For replay, rejection handling and historical evidence, continue with the [demo guide](docs/demo-guide.md). For a host-only consumer, stop the Compose consumers first and run `& $py -m fraudstream.consumer --model-dir $env:MODEL_DIR`.

## What was verified

In the [Milestone 7 stream run](docs/hybrid-evaluation.md), two consumers shared three source partitions. All **511 Kafka records** reconciled to 500 unique valid transactions, five identical replays and six permanent rejections delivered to the DLQ. PostgreSQL held 500 assessments and 253 alerts. Lag reached zero at the measured catch-up point. These are local observations for that input and model.

### Detection trade-offs

| Synthetic evaluation | Precision | Recall | F1 | Average precision | ROC-AUC |
|---|---:|---:|---:|---:|---:|
| M3 held-out ML, 15,000 events | 9.72% | 8.30% | 0.08955 | 0.05491 | 0.70628 |
| M7 ML-only, 9,000 events | 7.59% | 7.38% | 0.07483 | 0.05380 | 0.72989 |
| M7 hybrid-v1, same 9,000 | 1.65% | 75.17% | 0.03229 | 0.01653 | 0.49900 |

**Hybrid flagged 75.43% of events.** It found 101 additional anomalies and introduced 6,543 additional false positives versus ML alone. Recall rose while precision, F1 and ranking quality fell. Each compressed replay population fit inside five minutes, activating velocity on every event with sufficient history. The simulator does not explicitly model anomaly-specific bursts.

M3 and M7 used different populations. ML estimates are uncalibrated and hybrid scores are ordinal. Synthetic anomaly labels cannot establish real-world financial fraud effectiveness.

## Reliability and limits

At-least-once processing with idempotent database effects. Kafka and PostgreSQL commit separately. A crash can cause replay or duplicate dead letters. Recovery depends on retained records and intact storage. Bounded retries cover selected database failures. Unresolved failures require investigation and manual restart.

One broker, one database, plaintext local connections and an unauthenticated API limit this deployment to private experiments. API readiness does not measure ingestion freshness.

## Test and shut down

The verified suite contains 236 tests. Integration needs healthy Kafka and PostgreSQL, initialized topics and a database role with CREATEDB. Tests use temporary models and isolated test resources. Run before shutdown.

```powershell
.\.venv\Scripts\ruff.exe check .
.\.venv\Scripts\ruff.exe format --check .
.\.venv\Scripts\pytest.exe -m unit
.\.venv\Scripts\pytest.exe -m integration
docker compose --profile app --profile detect --profile stream down
```

Shutdown retains named volumes. Restore the same project name and model path to resume.

## Repository map

| Path | Responsibility |
|---|---|
| `src/fraudstream/common`, `producer` | [Event contract](docs/event-contract.md), [simulation](docs/simulation.md) and publishing |
| `src/fraudstream/consumer`, `database`, `migrations/` | [Processing](docs/processing-flow.md), [dead letters](docs/dlq-contract.md), [recovery](docs/failure-recovery.md) and schema |
| `src/fraudstream/features`, `detection`, `ml` | [Features](docs/feature-contract.md), [policy](docs/scoring-policy.md), training and evaluation |
| `src/fraudstream/api` | [Read API and pagination](docs/api-contract.md) |
| `tests/`, `scripts/`, `.github/workflows/` | Regression tests, isolated experiments and CI |
| `docs/` | Technical references, [interview questions](docs/interview-guide.md) and [resume guidance](docs/resume-guide.md) |

## Future work

Predefine more realistic arrival patterns and anomaly bursts, then evaluate fresh populations against a review budget. Profiling long account histories and testing replicated infrastructure are separate engineering experiments.
