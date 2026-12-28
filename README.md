# FraudStream

An educational project for learning event-driven fraud detection with synthetic
transactions. The producer publishes validated synthetic events to Kafka.
The consumer combines model and behavioral signals. Milestone 5 adds bounded
database retries, acknowledged dead letters and recovery by replay.
PostgreSQL stores transactions, assessments and alerts. The read-only API exposes
committed decisions, behavioral evidence, alerts and database statistics.

See [architecture](docs/architecture.md) and [event contract](docs/event-contract.md).

## Local setup in PowerShell

Use Python 3.12, Docker Desktop running Linux containers with Compose v2 or
newer, and free local ports 5432, 9092 and 8000. Run from the repository root.
The commands below use the virtual environment directly.

```powershell
py -3.12 -m venv .venv
.\.venv\Scripts\python.exe -m pip install -c constraints.txt -e ".[dev]"
if (!(Test-Path .env)) {
    (Get-Content .env.example).Replace('replace-with-local-password',[guid]::NewGuid().ToString('N')) | Set-Content .env -Encoding ascii
}
docker compose config --quiet
docker compose up -d --wait postgres kafka
docker compose run --rm topics
docker compose ps
.\.venv\Scripts\alembic.exe upgrade head
.\.venv\Scripts\alembic.exe current
.\.venv\Scripts\alembic.exe check
```

If using uv, replace the first two lines with `uv venv --python 3.12` and
`uv pip install -c constraints.txt -e ".[dev]"`. Preserve the local .env after
first startup. PostgreSQL initializes credentials only on a new volume.

## Offline machine learning

After installing the Python dependencies above, run either command without
Kafka, PostgreSQL or a .env file. Existing environments need the updated pins.

```powershell
.\.venv\Scripts\python.exe -m fraudstream.ml.train --size 3000 --accounts 150 --anomaly-rate 0.05 --output artifacts/smoke
.\.venv\Scripts\python.exe -m fraudstream.ml.train
```

The default run creates local reports, plots and a trusted pipeline in
`artifacts/ml`. See [evaluation](docs/ml-evaluation.md) and the
[feature contract](docs/feature-contract.md). Training and evaluation use
synthetic data exclusively. The selected logistic model scored 0.05491
average precision and 0.70628 ROC-AUC on the held-out test set. At the frozen
cutoff it achieved 9.72% precision and 8.30% recall (TN=14488, FP=223,
FN=265, TP=24). Scores are uncalibrated estimates. Real-world fraud detection
effectiveness has not been established.

## Frozen hybrid evaluation

**Hybrid-v1 flagged 75.43% of events for 75.17% recall and 1.65% precision.**
Its F1 was 0.03229 and ROC-AUC was 0.49900. ML alone had higher precision,
F1, average precision and ROC-AUC. Hybrid found 101 additional anomalies
at the cost of 6,543 additional false positives. Compressed replay time
triggered velocity for every event with sufficient history. The simulator
does not explicitly generate anomaly-specific velocity bursts. These
synthetic results do not establish real-world fraud effectiveness.

The [9,000-event evaluation](docs/hybrid-evaluation.md) includes paired
comparisons, reproduction instructions and a separate 511-record Kafka run.

## Synthetic producer

After setup, choose either host or Docker execution. Both examples use live
UTC timestamps and a fresh account population. For exact replay, specify
`--start`, `--seed` and `--simulation-id` and keep generator settings identical.
Use a new simulation ID whenever those inputs change to avoid conflicting IDs.

```powershell
.\.venv\Scripts\python.exe -m fraudstream.producer --count 1000 --tps 250
docker compose build producer
docker compose run --rm producer --count 100 --tps 50
```

See [simulation](docs/simulation.md) for reproducible runs, continuous
streaming, delivery counters and shutdown behavior.

## Stream consumer

Complete setup including migrations. On a fresh clone generate the trusted
local model once with the default offline training command above. Keep existing
trusted artifacts when present. On an empty topic with no other group members
run the following finite demonstration.

```powershell
.\.venv\Scripts\python.exe -m fraudstream.producer --count 500 --accounts 80 --tps 500
.\.venv\Scripts\python.exe -m fraudstream.consumer --count 500 --model-dir artifacts/ml
```

Omit `--count` for continuous consumption. For Docker use
`docker compose up -d --build --scale consumer=2 consumer`.
Instances share offsets. Permanent input errors count toward --count once
resolved through the [DLQ](docs/dlq-contract.md). On unresolved failure,
inspect the logs and follow [recovery and outage tests](docs/failure-recovery.md).
Finite consumers wait for enough unread records.
See [processing flow](docs/processing-flow.md) and [scoring policy](docs/scoring-policy.md).

## Read-only REST API

After the database migration above, start the API and open
[Swagger UI](http://127.0.0.1:8000/docs). The API needs PostgreSQL only.
It reads the original decisions even when Kafka and the consumer are offline.
An empty migrated database returns empty lists and zero counts.

```powershell
docker compose up -d --build api
Invoke-RestMethod http://127.0.0.1:8000/health/live
Invoke-RestMethod http://127.0.0.1:8000/health/ready
Invoke-RestMethod http://127.0.0.1:8000/api/v1/stats
$page = Invoke-RestMethod 'http://127.0.0.1:8000/api/v1/transactions?limit=5'
$page.items
Invoke-RestMethod 'http://127.0.0.1:8000/api/v1/alerts?risk_level=HIGH'
```

See the [API contract](docs/api-contract.md) for detail endpoints, filters,
cursor examples and score interpretation. This unauthenticated demonstration
is for local synthetic data only.

Allow a few seconds for startup. For a host process instead, run
`.\.venv\Scripts\uvicorn.exe fraudstream.api.main:app --no-access-log`. For migrations inside
Docker use `docker compose run --rm api alembic upgrade head`.

## Verification and shutdown

The finalized local regression totals for Milestones 1, 2 and 3 were 37,
61 and 98 tests respectively. Consumer integration tests train a small
temporary model and use isolated databases and topics.

```powershell
.\.venv\Scripts\ruff.exe check .
.\.venv\Scripts\ruff.exe format --check .
.\.venv\Scripts\pytest.exe -m unit
.\.venv\Scripts\pytest.exe -m integration
docker compose --profile app --profile stream --profile detect down
```

Integration requires both services and initialized topics. Tests read Kafka
metadata, create and delete a unique Kafka topic, and migrate a temporary database using
the local role's CREATEDB privilege. Infrastructure failures fail the tests.
Only on a disposable database, run `.\.venv\Scripts\alembic.exe downgrade base`
to drop all four tables, then repeat the upgrade. Shutdown retains named volumes.
GNU Make targets are optional.

## Stack and limitations

Python 3.12, Pydantic v2 and Pydantic Settings, FastAPI/Uvicorn, confluent-kafka,
Kafka 4.1.1 in KRaft mode, PostgreSQL 17.12, SQLAlchemy 2, Psycopg 3, Alembic,
Pytest, Ruff, Docker Compose and GitHub Actions.

Single broker, single database, plaintext development networking and no high
availability. API readiness checks PostgreSQL connectivity, migration and table access. Replays can duplicate events.
Use synthetic data only. Keep secrets in the ignored .env file.
