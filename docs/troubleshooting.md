# Troubleshooting a local run

Stay in the same checkout and shell. Confirm the project name before changing service state. Keep .env, the trusted model and both named volumes. Avoid printing expanded Compose configuration because it may contain the database password.

```powershell
$env:COMPOSE_PROJECT_NAME
$env:MODEL_DIR
docker compose ls -a
docker compose --profile app --profile detect --profile stream config --quiet
docker compose ps -a
docker compose logs --tail 40 postgres kafka consumer api
```

## Setup and configuration failures

| Symptom | Check and action |
|---|---|
| Interpreter or package mismatch | Run `.\.venv\Scripts\python.exe -V`. Use Python 3.12. If the Windows launcher cannot find it, use the [uv setup](../README.md). Run `uv pip check` and reinstall with the constraints file from the root. Rebuild Docker images after dependency changes. |
| Docker cannot connect or services exit | Check `docker info` and `docker compose version`. Start Docker Desktop in Linux container mode, check disk space and inspect service logs. A completed topics container with exit 0 is normal. |
| Address in use | Run `Get-NetTCPConnection -State Listen -LocalPort 5432,9092,8000 -ErrorAction SilentlyContinue` and identify the owner. Stop only a known conflicting stack. Changing project names isolates storage but cannot free ports. Kafka advertises a fixed host port. |
| PostgreSQL rejects credentials after restart | The initial role, password and database are established on first volume initialization. Restore the matching local settings and check shell overrides. Changing .env cannot rotate an initialized role. Use an authorized database administrator for credential recovery. |
| Revision mismatch or missing tables | Confirm the target project and database. Run `.\.venv\Scripts\alembic.exe current`, `.\.venv\Scripts\alembic.exe heads`, then `.\.venv\Scripts\alembic.exe upgrade head` and `.\.venv\Scripts\alembic.exe check`. Stop for unexpected drift, permissions or unknown revisions. Do not stamp over missing schema. |
| Model missing, incompatible or unreadable | Check MODEL_DIR on the host and the read-only /models bind inside Compose. Keep pipeline.joblib, metadata.json and metadata.sha256 together. Check dependency versions, input order and digests. Restore a trusted matching bundle or train into a new directory for a fresh demo. Never bypass validation. |
| Topic initialization fails | Wait for broker health and run `docker compose run --rm topics`. The job verifies three source partitions and one DLQ partition. Investigate drift before proceeding. Changing partition counts can remap account keys. |

## Streaming and recovery

```powershell
docker compose exec -T kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server kafka:29092 --describe --group fraud-detector-v1
docker compose exec -T kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:29092 --list
```

- **Idle consumer.** Check the producer's acknowledged count, exact topic and group. A finite consumer waits for its own resolved count. Other workers can consume part of a batch. An existing offset at the end means there is no unread work. Publish fresh synthetic input or stop the waiting instance gracefully.
- **No assignment or rising lag.** Wait for group stabilization and check member IDs. A fourth reader can be idle. A dash can indicate no committed position. Check worker logs for startup failure, loss of ownership or long operations. Monitor partition lag separately from API counts.
- **Connection refused.** Hosts use 127.0.0.1:9092 and containers use kafka:29092. Confirm broker health and advertised listeners. A short outage can recover during polling. Restart an exited consumer after connectivity returns.
- **Duplicate or conflict.** An identical UUID and validated event can confirm existing effects. A changed payload under that UUID produces CONFLICT. Use a new simulation ID for independent input. Missing assessments or inconsistent alerts require investigation and restoration of trustworthy state before restart.
- **DLQ failure.** Verify the destination topic, broker and delivery callback. A failed or timed-out delivery stops the worker with the source unresolved. A replay can publish twice. Compare rejection_id and source coordinates within the same topic lifetime. There is no automatic redrive.
- **Database retry exhaustion.** Inspect availability, lock waits, permissions and credentials. Defaults allow four attempts and a 15-second retry-start budget. Fix the cause first. Internal failures and inference errors require correction, not continuous restart.
- **Uncertain commit.** Read the saved group positions and verify durable effects. The worker stops on ambiguous offset results. Resume from the group state without forcing an offset. See [failure classification](failure-recovery.md).

## HTTP symptoms

```powershell
Invoke-RestMethod http://127.0.0.1:8000/health/live
Invoke-RestMethod http://127.0.0.1:8000/health/ready
```

Allow startup time. If live succeeds but ready returns 503, check database connectivity, migration and table access. A healthy API can still serve stale results. Compare latest_processed_at with lag. For 422, preserve filters when reusing a cursor. A 500 on historical detail warrants checking the stored decision and application logs.

## Resume safely

After resolving the cause, keep the same project, model, group and topic names. Confirm the migration before starting workers. For the two-worker demo use the following commands.

```powershell
docker compose stop consumer
docker compose up -d --wait postgres kafka
docker compose run --rm topics
.\.venv\Scripts\alembic.exe current
docker compose up -d --scale consumer=2 consumer api
docker compose exec -T kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server kafka:29092 --describe --group fraud-detector-v1
```

Recheck until assignment stabilizes. Compare counts with [the demo](demo-guide.md). For shutdown use `docker compose --profile app --profile detect --profile stream down`. Avoid volume removal, offset resets and destructive downgrades. If records have expired, the broker cannot replay them.
