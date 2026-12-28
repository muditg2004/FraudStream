# FraudStream read API v1

Local base URL `http://127.0.0.1:8000`. Open [Swagger UI](http://127.0.0.1:8000/docs)
or retrieve `/openapi.json` for machine-readable schemas. All business
operations are GET requests and read committed PostgreSQL data. No model,
consumer or broker connection is required. This is a synthetic educational
demo on loopback without authentication, authorization, TLS termination
or public deployment hardening. No unrestricted CORS policy is enabled.
Keep it private. Never send customer data, secrets or credentials in URLs.

## Routes

| GET path | HTTP 200 body |
| --- | --- |
| /health/live | `{"status":"alive"}` while the process can respond |
| /health/ready | `{"status":"ready"}` when the expected migration and mapped tables are accessible |
| /api/v1/transactions | Page of assessed transactions |
| /api/v1/transactions/{transaction_id} | Historical decision for a transaction UUID |
| /api/v1/alerts | Page of alerts with transaction and assessment fields |
| /api/v1/alerts/{alert_id} | Same historical decision selected by alert UUID, including the alert object |
| /api/v1/stats | One database snapshot of counts and timestamps |

## Filters and ordering

All filters are optional and combined with AND. Unknown and repeated query keys return 422, even when the values agree.
Only the two lists accept query parameters. Supply limit as decimal digits. Use exact, case-sensitive values. Both lists accept account_id
(a non-whitespace identifier of 1–64 characters), limit (integer 1–100,
default 50) and cursor (opaque string up to 512 characters).

| List | Additional parameters |
| --- | --- |
| Transactions | risk_level LOW, MEDIUM or HIGH. channel online, pos or atm. merchant_category electronics, groceries, travel, dining or other. late_event boolean. event_from and event_to timestamps |
| Alerts | risk_level MEDIUM or HIGH. created_from and created_to timestamps |

Supply ISO 8601 timestamps with T and Z or a numeric UTC offset. URL-encode
the plus sign in positive offsets. The lower bound is inclusive and the upper
bound exclusive. When both are present the lower bound must be earlier.
Event filters apply to transaction event_time. Alert filters apply to alert
created_at. All output instants are UTC. Processing, assessment and alert
timestamps are database times that can differ from simulated event time.

Transaction pages descend by (processed_at, transaction_id). Alert pages
descend by (created_at, alert_id). One statement fetches at most limit + 1
rows, including the lookahead. A page contains items (array), limit (integer),
has_more (boolean) and next_cursor (string or null). For example an empty
page at the default limit is

```json
{"items":[],"limit":50,"has_more":false,"next_cursor":null}
```

Send next_cursor verbatim as cursor with the same endpoint and filters.
Page size may change. A final page has has_more false and next_cursor null.
The canonical URL-safe base64 v1 token binds a timestamp, UUID, list type
and digest of normalized filters. It is unsigned and confers no privileges.
Each request sees its own committed snapshot. Concurrent inserts above a
cursor can be missed until a refresh. External changes to sort keys or
filters can cause omissions or repeats. There is no cross-request snapshot.

## Fields and interpretation

Transaction items include the [original v1 transaction](event-contract.md),
processed_at, late_event, risk_level, ml_probability, rule_score,
final_risk_score, model_version, scoring_policy_version and nullable alert_id.
Amounts are integer INR minor units. Alert items include alert_id,
transaction_id, risk_level, created_at, reasons, account_id, event_time,
amount_minor, currency and the three scores.

Details extend a transaction item with assessment_created_at, feature_snapshot,
rule_reasons and alert (null or the persisted alert with both UUIDs, risk_level,
created_at and reasons). Historical evidence is returned as stored. Decimal
means and ratios remain strings when present. Device familiarity and these
two historical fields may be null. See [feature definitions](feature-contract.md).
Reasons can include VELOCITY, SPENDING, UNFAMILIAR_DEVICE, BEHAVIOR_TRIGGERED,
STRONG_EVIDENCE, ML_THRESHOLD_MET and INSUFFICIENT_HISTORY. Their original
observations, thresholds and flags are retained.

The model estimate is uncalibrated. Rule and final scores are ordinal evidence
and hybrid policy scores. A HIGH alert is a review signal. It establishes
neither fraud nor a calibrated probability. The example below shows strong
velocity evidence even though the original ML threshold was not met.

### Observed transaction and alert detail

Both UUID routes returned this decision during the isolated 320-record run.

```json
{
  "ml_probability": 0.008954104498653567,
  "rule_score": 1,
  "final_risk_score": 1,
  "schema_version": 1,
  "transaction_id": "09d81c2f-df1a-5a75-8387-a828d4046809",
  "account_id": "ACC-2f73143f552d5d7eba05fcdcc51e2bcc",
  "event_time": "2026-12-01T00:00:31.200000Z",
  "amount_minor": 64019,
  "currency": "INR",
  "merchant_id": "MER-OTH-057",
  "merchant_category": "other",
  "channel": "pos",
  "country": "IN",
  "device_id": "DEV-2f73143f552d5d7eba05fcdcc51e2bcc-0",
  "processed_at": "2026-12-28T07:50:48.169727Z",
  "late_event": false,
  "risk_level": "HIGH",
  "model_version": "m3-3b6643912702b142",
  "scoring_policy_version": "hybrid-v1",
  "alert_id": "f8eb8729-d841-4d32-a808-4ecbd725b6c6",
  "assessment_created_at": "2026-12-28T07:50:48.169727Z",
  "feature_snapshot": {
    "prior_count": 10,
    "count_5m": 10,
    "count_1h": 10,
    "amount_1h_minor": 2186750,
    "mean_minor": "218675",
    "amount_ratio": "0.2927586601120384131702297931",
    "device_seen": true,
    "late_event": false,
    "ml_threshold": 0.07292862986252742,
    "ml_positive": false,
    "rules": {
      "velocity": 5,
      "min_history": 5,
      "spend_ratio": 3,
      "strong_velocity": 10,
      "strong_spend_ratio": 6
    },
    "artifact_sha256": "d6f997d2c80a0da5d53d97736cd7fc121e6d8b394a613f43253384997d750191"
  },
  "rule_reasons": [
    {
      "code": "VELOCITY",
      "strong": true,
      "observed": 10
    },
    {
      "code": "BEHAVIOR_TRIGGERED"
    },
    {
      "code": "STRONG_EVIDENCE"
    }
  ],
  "alert": {
    "alert_id": "f8eb8729-d841-4d32-a808-4ecbd725b6c6",
    "transaction_id": "09d81c2f-df1a-5a75-8387-a828d4046809",
    "risk_level": "HIGH",
    "created_at": "2026-12-28T07:50:48.169727Z",
    "reasons": [
      {
        "code": "VELOCITY",
        "strong": true,
        "observed": 10
      },
      {
        "code": "BEHAVIOR_TRIGGERED"
      },
      {
        "code": "STRONG_EVIDENCE"
      }
    ]
  }
}
```

### Observed statistics

```json
{
  "total_transactions": 320,
  "total_assessments": 320,
  "total_alerts": 132,
  "total_accounts": 40,
  "late_transactions": 0,
  "risk_distribution": {
    "LOW": 188,
    "MEDIUM": 106,
    "HIGH": 26
  },
  "alert_rate": 0.4125,
  "latest_processed_at": "2026-12-28T07:50:48.244324Z",
  "generated_at": "2026-12-28T07:51:10.714560Z"
}
```

One statement counts transactions, assessments, alerts and account_state
rows separately. total_accounts counts rows in account_state, one per tracked
account. late_transactions counts flagged transaction rows.
risk_distribution counts assessments by level. alert_rate equals total_alerts
divided by total_transactions, or 0.0 for an empty database. latest_processed_at
is the maximum transaction processing timestamp or null. generated_at is the
database statement time. Empty counts are zero including every risk level.
These measures describe persisted state. Inspect Kafka administration and
consumer logs separately for source positions, duplicates, DLQ and throughput.
The alert rate measures policy activity on synthetic data. It cannot establish
fraud prevalence or detection accuracy.

## Lifecycle and errors

One application-owned engine is disposed on shutdown. Injected engines
remain caller-owned. Database requests use one session, closed on success
or failure. The API engine defaults to read-only transactions with 3 s
connection and pool checkout timeouts and 5 s per statement. Network delays
and multiple statements can extend overall latency. Liveness does no I/O
against external services. Readiness requires Alembic revision 6e50888bd605
and access to mapped columns on all four application tables. Run migrations
separately. Readiness says nothing about stream freshness.

| HTTP status | Meaning |
| --- | --- |
| 404 | Unknown valid resource UUID |
| 422 | Invalid parameter, UUID, interval or cursor |
| 503 | PostgreSQL unavailable, transient resource failure, query cancellation or failed readiness |
| 500 | Unexpected error, programming failure or inconsistent required decision data |

Errors use a safe detail string, for example `{"detail":"database unavailable"}`.
A stored transaction missing its assessment is omitted from lists and returns
500 on direct lookup. Error logs use fixed messages and error class or status. The Docker API
command disables Uvicorn access logging to keep raw request URLs out of logs.
Use --no-access-log when running Uvicorn directly.

## Verification scope

The examples above came from HTTP requests to the running Docker API.
In the original demonstration, stopping the consumer and Kafka left reads
available. Stopping PostgreSQL produced 503 on readiness and database reads
while liveness returned 200. Restoring PostgreSQL recovered readiness without
an API restart. Automated tests use separate disposable databases for missing
schema and incomplete decision cases. Injected programming and response
validation failures exercise error handling independently of these observations.

## PowerShell walkthrough

After README setup and migration, the following commands work with a populated database.

```powershell
docker compose up -d --build api
$base = 'http://127.0.0.1:8000'
Start-Process "$base/docs"
Invoke-RestMethod "$base/health/ready"
Invoke-RestMethod "$base/api/v1/stats"
$url = "$base/api/v1/transactions?risk_level=HIGH&limit=5"
$page = Invoke-RestMethod $url
if ($page.has_more) {
    Invoke-RestMethod "$url&cursor=$($page.next_cursor)"
}
if ($page.items.Count) {
    $id = $page.items[0].transaction_id
    Invoke-RestMethod "$base/api/v1/transactions/$id"
    $alert = $page.items[0].alert_id
    Invoke-RestMethod "$base/api/v1/alerts/$alert"
}
Invoke-RestMethod "$base/api/v1/alerts?risk_level=MEDIUM&limit=10"
```

To reproduce the input, use a fresh isolated Compose project with free
ports, a trusted original model, initialized topics and migrated database.
Do not share volumes with a development run.

```powershell
docker compose run --rm --build producer --count 320 --seed 84 --accounts 40 --simulation-id m6lab --start 2026-12-01T00:00:00Z --tps 100
docker compose up -d --build consumer api
docker compose exec -T kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server kafka:29092 --describe --group fraud-detector-v1
```

Wait for zero lag before comparing results. The input sequence is reproducible.
Processing timestamps and generated alert UUIDs vary between fresh databases.
