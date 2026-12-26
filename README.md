# FraudStream

An educational project for learning event-driven fraud detection with synthetic
transactions. Milestone 1 provides infrastructure, a validated transaction
contract, database schema and health API. The planned flow is producer → Kafka →
stateful consumer → rules and ML → PostgreSQL → query API. All processing,
training and business endpoints remain future work.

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
docker compose --profile app down
```

Integration requires both services and initialized topics. Tests read Kafka
metadata and create, migrate and drop a randomly named test database using
the local role's CREATEDB privilege. Infrastructure failures fail the tests.
Only on a disposable database, run `.\.venv\Scripts\alembic.exe downgrade base`
to drop all four tables, then repeat the upgrade. Shutdown retains named volumes.
GNU Make targets are optional.

## Stack and limitations

Python 3.12, Pydantic v2 and Pydantic Settings, FastAPI/Uvicorn, confluent-kafka,
Kafka 4.1.1 in KRaft mode, PostgreSQL 17.12, SQLAlchemy 2, Psycopg 3, Alembic,
Pytest, Ruff, Docker Compose and GitHub Actions.

Single broker, single database, plaintext development networking and no high
availability. Readiness checks database connectivity only. No delivery guarantees.
Use synthetic data only. Keep secrets in the ignored .env file.
