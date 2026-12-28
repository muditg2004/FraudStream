# Stream processing

## PowerShell startup

Use the [README](../README.md) environment, .env and separate trusted demo model.
For this alternative host workflow skip the Compose consumer startup. Keep
MODEL_DIR set to the trained directory. The default without an override is
artifacts/ml. Joblib requires a trusted source. Keep generated files out of Git.

```powershell
docker compose up -d --wait postgres kafka
docker compose run --rm topics
.\.venv\Scripts\alembic.exe upgrade head
.\.venv\Scripts\python.exe -m fraudstream.consumer
```

Run the producer in another terminal. Stop with Ctrl+C. For a finite host
run append `--count 500`. This waits for 500 records, including duplicates.
Do not run competing instances when a particular instance must receive all
records. To run in Docker instead, after setup and migrations, use

```powershell
docker compose build consumer
.\.venv\Scripts\python.exe -m fraudstream.producer --count 7 --accounts 1 --tps 10
docker compose run --rm consumer --count 7
docker compose up -d --scale consumer=2 consumer
docker compose logs -f consumer
```

Stop following logs with Ctrl+C. Use `docker compose stop consumer` to send
SIGTERM. The consumer finishes the current attempt before closing. Shutdown
can wait for database locks or network operations. Compose allows 30 seconds.
Use `docker compose --profile detect --profile app --profile stream down`
to stop services and keep named volumes.

## Configuration

Settings reads .env and environment overrides. TRANSACTION_TOPIC defaults to
transactions.v1, CONSUMER_GROUP_ID to fraud-detector-v1. The host uses
KAFKA_BOOTSTRAP_SERVERS=127.0.0.1:9092 and POSTGRES_HOST=127.0.0.1,
POSTGRES_PORT=5432. POSTGRES_USER, POSTGRES_PASSWORD and POSTGRES_DB must
match the initialized database. MODEL_DIR selects the trusted folder, with
--model-dir overriding it on the host. Compose mounts MODEL_DIR read-only at
/models and uses kafka:29092 and postgres:5432. The detect profile waits for
healthy services and successful topic initialization. Startup loads one
Predictor and checks the current Alembic revision and expected tables.
Missing or incompatible prerequisites prevent consumption.

## One record at a time

1. Subscribe with automatic commits, offset storage and topic creation
   disabled. Use earliest when there is no valid saved position. Reject invalid
   UTF-8, invalid TransactionEvent JSON or a key unequal to the UTF-8 account ID.
2. Begin one PostgreSQL transaction at the default READ COMMITTED isolation.
   Reserve the UUID with INSERT ON CONFLICT DO NOTHING RETURNING. A concurrent
   insertion waits for the first outcome. Compare all validated event fields on
   collision, including normalized time, excluding processing metadata.
   Confirm the stored assessment and snapshot, an account maximum at least
   as recent as the event, and a matching alert (level and reasons) for
   MEDIUM/HIGH or no alert for LOW. Missing or inconsistent effects, including
   snapshots from before checksum recording, stop processing without offset
   advancement. An identical complete replay performs no writes or inference.
3. For a new event, insert account state if absent and SELECT FOR UPDATE that
   account. One aggregate statement reads the committed observed history after
   acquiring the lock. READ COMMITTED gives this next statement a fresh
   snapshot including the previous lock holder's committed writes. The current
   reservation is explicitly excluded. It uses count, filtered counts and sums, and bool_or for
   device familiarity. The account/time index supports this query. Lifetime
   baselines can still scan a long account history.
4. Compute [features](feature-contract.md), run the loaded model and evaluate
   [hybrid-v1](scoring-policy.md). Persist the late flag, assessment, snapshot,
   structured reasons and any alert. Advance max_event_time only forward and
   refresh updated_at. A failure rolls the entire transaction back.
5. Permanent input errors and conflicting UUIDs follow the
   [DLQ path](dlq-contract.md). For transient database failures repeat steps
   2 through 4 within [retry limits](failure-recovery.md).
6. Only after database commit, duplicate confirmation or successful
   dead-letter acknowledgment, synchronously commit
   offset + 1 for that partition. Require exactly one error-free result matching
   the requested topic, partition and next offset. Any exception or mismatch
   stops the instance before another poll. Closing does not auto-commit.

A crash between commits or an ambiguous Kafka response can cause replay.
This is at-least-once processing with idempotent business effects. Database
and Kafka commits do not form a distributed transaction. One consumer processes
sequentially. With three partitions at most three group members read in parallel.
Rebalances may overlap work, especially after long stalls. Row locks serialize
account updates but cannot enforce complete historical order across ownership
changes or partitions. Lateness is relative to the observed maximum. Assessments
are snapshots and never recomputed retroactively.

## Operations

Lifecycle and failures use JSON logs. DEBUG adds record positions and decisions.
The final stdout JSON counts received data records, processed new committed
transactions, confirmed duplicates, invalid inputs (including conflicts),
alerts committed, processing_failures during business processing,
committed_offsets confirmed synchronously and commit_failures. A committed
transaction can count as processed even if Kafka acknowledgment fails.
Elapsed seconds include startup and close. Fatal poll and startup errors exit nonzero
without counting a data record. An interrupted run reports interrupted=true.

Retries do not increment received. transient_failures counts failed attempts,
retries counts extra attempts started and exhausted counts spent retry
budgets. processing_failures counts unresolved business processing exits,
including internal_failures for unexpected non-retry failures. dead_lettered
counts confirmed publications and dlq_failures includes unresolved deliveries.
assignments, revocations and losses count callback invocations. poll_errors
counts broker notifications, potentially many per outage. A hard exit can
prevent the final summary. Reconcile Kafka positions with database rows.

An unresolved record stops the instance with nonzero status.
[Recovery instructions](failure-recovery.md) cover restart and replay.
