# Consumer failure recovery

## Decisions for one source record

| Failure | Action |
| --- | --- |
| Permanent input problem | Send a [dead letter](dlq-contract.md), await delivery, then commit the next source offset |
| Pool checkout timeout, disconnected connection, driver operational failure without SQLSTATE | Retry the same event in a new session and transaction |
| PostgreSQL 08000/08001/08003/08006/08007, 40001, 40P01, 55P03, 57P01–57P03, 53300 | Retry connection, transaction, lock or temporary availability failures within budget |
| Other database errors including 57014 cancellation, incomplete effects, feature or inference failure, unexpected exceptions | Stop without acknowledging the unresolved record |
| Untrusted or incompatible model, unavailable database at startup or wrong migration | Resolve prerequisites before restarting |
| Unknown ownership, unconfirmed delivery or source commit | Stop and recover from the group's saved offsets |

An invalid credential can also surface as an operational failure without
a SQLSTATE. Check configuration after exhaustion. The consumer never sends
an infrastructure failure to the DLQ. The API engine is unchanged.

## Settings

Set these in .env. The consumer validates ranges at startup.

| Setting | Default | Purpose |
| --- | ---: | --- |
| RECOVERY__ATTEMPTS | 4 | Includes the original attempt |
| RECOVERY__INITIAL_MS | 250 | Initial interruptible delay, doubles after each retry |
| RECOVERY__MAX_MS | 2000 | Delay ceiling |
| RECOVERY__BUDGET_MS | 15000 | Monotonic deadline for starting another attempt |
| RECOVERY__CONNECT_SECONDS | 3 | Limit connection establishment |
| RECOVERY__POOL_SECONDS | 3 | Limit pool checkout waits |
| RECOVERY__LOCK_MS | 2000 | Release blocked transactions early enough to retry |
| RECOVERY__STATEMENT_MS | 5000 | Bound each statement, above the lock timeout |
| RECOVERY__DLQ_MS | 5000 | Delivery timeout and shared queue/callback wait budget |

Default delays are 250, 500 and 1000 ms. Each attempt calls Processor.process
again. Its session context commits or rolls back and closes before backoff.
The budget cannot interrupt a running attempt. Multiple SQL statements,
network stalls, inference and synchronous Kafka operations can extend elapsed
time. These limits give no absolute wall-clock guarantee.

## Group and replay

Auto commit and offset storage are disabled. Each instance handles one record
at a time. Assignment and revocation callbacks update the local partition set
and log changes without committing. Loss stops the instance. Check ownership
before handling and before committing. The 300 s max poll interval leaves
headroom above ordinary retries, the final attempt, DLQ wait and offset RPC.
The classic group session timeout is 10 s with 3 s heartbeats. A transport,
all-brokers-down, timeout or retriable notification opens a five-second
recovery window during polling. Assignment or data clears it. An idle client
can stop conservatively even after connectivity returns. Fatal errors and
unknown failures stop immediately.

Callbacks may arrive late. Overlapping work remains possible. Account locks
and unique transaction IDs protect database effects. Partition order gives
no global event-time order. At most three consumers get partitions here.

* Before database commit, a failed transaction rolls back. Restart retries it.
* After database commit, even if the database response was lost, replay
  verifies the identical transaction, assessment, account state and alert
  before advancing. No second write or inference is required. If the
  original transaction disappears after the ID collision, processing stops.
  Only a verified payload mismatch qualifies as a conflict.
* The synchronous source commit must return exactly one matching, error-free
  next position. A lost reply can mean either replay or resume after the
  record. Never retry a stale commit after reassignment.
* A confirmed DLQ send can repeat before source commit. Use rejection_id.
* SIGINT and SIGTERM stop polling and interrupt retry waits. An active
  database operation can finish. An enqueued DLQ send waits for confirmation
  within budget. Only resolved work may be acknowledged. Compose can kill
  the process after 30 s. Open transactions then roll back on disconnect,
  and durable work may replay.

This is at-least-once processing within Kafka retention. If group offsets
expire or fall outside the retained log, earliest starts at the oldest
available record. Expired events cannot be recovered this way. A stopped
single broker is unavailable and one replica cannot tolerate volume loss.

## Restart in PowerShell

Inspect logs, fix the underlying fault and preserve both named volumes.
Use the same project, topic and group. Avoid resetting offsets.

```powershell
docker compose logs --tail 80 consumer postgres kafka
docker compose up -d --wait postgres kafka
docker compose run --rm topics
docker compose up -d --build --scale consumer=2 consumer
docker compose exec -T kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server kafka:29092 --describe --group fraud-detector-v1
```

For host execution use the [processing instructions](processing-flow.md).
Verify migration and trusted model compatibility before restart.

## Reproduce the isolated experiment

Requires README dependencies, .env with default endpoints and topics, and
trusted artifacts/ml. Use a separate PowerShell session with free ports
5432 and 9092. Only run on a fresh dedicated project. This script stops
both services individually and kills a child consumer. Never point it at
shared services. The parent checks for empty test storage before sending events. Both parent
and crash helper require the lab's published ports and named data volumes. Do not use -v during
recovery. Keep the resulting volumes for inspection.

```powershell
$env:COMPOSE_PROJECT_NAME = "fsm5lab"
docker compose up -d --wait postgres kafka
docker compose run --rm topics
.\.venv\Scripts\alembic.exe upgrade head
docker compose build consumer
.\.venv\Scripts\python.exe -u scripts/reliability_demo.py
docker compose exec -T kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server kafka:29092 --describe --group fraud-detector-v1
docker compose --profile detect down
Remove-Item Env:COMPOSE_PROJECT_NAME
```

The script checks broker assignments and committed positions against high
watermarks, reads DLQ messages and compares transaction IDs, history counts,
alert levels and account maxima to the generated population. Example SQL
before shutdown follows.

```sql
SELECT count(*) AS transactions, count(a.transaction_id) AS assessed,
       count(f.alert_id) AS alerts, count(DISTINCT t.account_id) AS accounts
FROM transactions t LEFT JOIN risk_assessments a USING(transaction_id)
LEFT JOIN fraud_alerts f USING(transaction_id);

SELECT account_id FROM account_state JOIN
  (SELECT account_id, max(event_time) AS latest FROM transactions GROUP BY account_id) t
  USING(account_id) WHERE max_event_time <> latest;
```

## Observed local run

Seed 84, population lab5, 40 accounts. An actual child process exited 71
at the first Kafka commit call. One transaction and assessment were durable,
with no committed source position. Restart confirmed the duplicate and reached
[0, 1, 0] in 9.94 s. Broker assignments changed from [0,1,2] to [2] and
[0,1], then back to one owner after Docker SIGTERM. Both deliberate Docker
stops exited 0.

| Boundary | Next offsets by partition | Transactions / assessments / alerts |
| --- | --- | --- |
| Before PostgreSQL outage | 81, 87, 138 | 300 / 300 / 113 |
| After PostgreSQL recovery | 81, 87, 139 | 301 / 301 / 114 |
| After Kafka recovery and final event | 81, 88, 139 | 302 / 302 / 115 |

PostgreSQL stopped with a consumer active. Four failed attempts including
three retries produced one exhaustion and one processing failure. Positions
held at 306 total. Stop through failure took 19.73 s. Restore through
restart and verification took 11.70 s. Kafka stopped while idle after
record 307. The consumer counted 17 broker error notifications and exited
nonzero. Detection including stop took 8.50 s. Database counts held and
saved positions survived. Restore through restart and catch-up took 16.84 s.
Both recoveries required restarting the consumer on the original volumes.
These observations include Docker operations and are not service targets.

308 source positions equal 302 unique valid events plus two identical
replays plus four permanent rejections. Three duplicate confirmations
include the additional crash redelivery. The hard-exited child made the
first database write, so surviving summaries count 301 new writes and 308
confirmed source commits. No source commit or DLQ failure occurred in this
run. DLQ coordinates were missing payload (0,80), JSON (1,86), conflict
(2,136) and wrong key (2,137). Final lag was zero across all partitions.

Separate integration tests inject exceptions before database commit, after
a real database commit (simulated SQLSTATE 08007), on
both sides of a real Kafka commit and after real DLQ delivery. These are
simulated response losses, distinct from the child hard exit. The outage
exercise does not test broker death during an in-flight commit, disk loss,
network partitions, prolonged stalls or multi-broker failover. Windows
interactive Ctrl+C was not manually exercised.
