# FraudStream

An educational project for learning event-driven fraud detection with synthetic
transactions. The producer publishes validated synthetic events to Kafka.
Milestone 3 adds offline training, evaluation and standalone prediction.
The schema and health API are in place. Consumer processing, transaction
persistence, hybrid scoring and business endpoints remain planned.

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

## Health API

```powershell
docker compose up -d --build api
Invoke-RestMethod http://127.0.0.1:8000/health/live
Invoke-RestMethod http://127.0.0.1:8000/health/ready
```

Allow a few seconds for startup. For a host process instead, run
`.\.venv\Scripts\uvicorn.exe fraudstream.api.main:app`. For migrations inside
Docker use `docker compose run --rm api alembic upgrade head`.

## Verification and shutdown

```powershell
.\.venv\Scripts\ruff.exe check .
.\.venv\Scripts\ruff.exe format --check .
.\.venv\Scripts\pytest.exe -m unit
.\.venv\Scripts\pytest.exe -m integration
docker compose --profile app --profile stream down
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
availability. Readiness checks database connectivity only. Replays can duplicate events.
Use synthetic data only. Keep secrets in the ignored .env file.
