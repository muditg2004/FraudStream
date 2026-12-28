# Architecture

## Implemented

Compose runs a combined KRaft controller and broker plus PostgreSQL on a private
project network. Host ports bind to loopback. Containers use kafka:29092 and
postgres:5432. Host clients use 127.0.0.1 ports 9092 and 5432. Separate named
volumes retain Kafka metadata and logs and the database across restarts.

The topics job waits for Kafka and creates transactions.v1 (3 partitions)
and transactions.dlq.v1 (1 partition), each with one replica. Automatic creation
is disabled. Rerunning the job preserves existing topics. Integration tests detect
partition drift. The API profile has only a PostgreSQL dependency. Liveness has
no network dependency. API readiness checks the migration revision and reads
the schema of all four tables without fetching business rows.

Alembic owns the schema. Transactions store positive BIGINT amounts and index
account/time and processing time. Account state tracks maximum event time per
account. Assessments share the transaction primary key. A unique foreign key
limits alerts to one per assessment. Scores are bounded to [0,1] and risk levels
to LOW, MEDIUM or HIGH. JSONB stores snapshots and reasons. Alerts are indexed
by level and creation time. Sessions use UTC and timestamp columns preserve instants.

Application logs use the fraudstream namespace and JSON with an allowlist for
context. Use constant event messages. Never put credentials or payloads in messages.

The optional stream profile runs the synthetic producer after topic initialization.
It uses the same Dockerfile as the API and requires no database connection.
Only the validated event crosses the Kafka boundary. The publisher tracks
broker acknowledgments independently of local queue acceptance. See
[simulation](simulation.md) for replay, partitioning and failure behavior.

## Offline model

The training CLI uses the simulator directly. Three independent populations
produce ordered batches in memory. Training fits preprocessing and classifiers,
validation selects a pipeline and threshold, and the held-out partition measures
the frozen choice. No messages are consumed and no database is accessed.
The local Joblib pipeline and JSON metadata feed a reusable Predictor.
It shares the [transaction extractor](feature-contract.md) with training.
See [evaluation](ml-evaluation.md) for regeneration and trust requirements.

## Stream processing

The detect profile runs sequential consumers in fraud-detector-v1. Each loads
one trusted Predictor. PostgreSQL serializes updates for each account. The
consumer commits offsets synchronously after a durable assessment or confirmed
replay. See [processing flow](processing-flow.md) and [policy](scoring-policy.md).
On permanent rejection the same consumer sends a metadata-only
[dead letter](dlq-contract.md) and waits for its Kafka delivery callback
before committing the source position. Eligible database failures retry the
same record in a fresh transaction. Unresolved outcomes stop that instance.
See [failure recovery](failure-recovery.md) for the separate durability
boundaries, group ownership and single-broker limits.


## Read-only HTTP access

The [v1 API](api-contract.md) reads committed PostgreSQL results. FastAPI
owns one SQLAlchemy engine per application lifespan unless a caller injects
one. Synchronous handlers use request-scoped sessions. The API's own
connections default to read-only transactions. The producer, consumer and
migration engines retain their existing behavior.

Transaction queries join assessments and optionally alerts. Detail queries
keep the transaction visible if its assessment disappears, so the API can
report a consistency error. Alert pages start from fraud_alerts. Keyset
pagination uses a timestamp and UUID. Statistics use one SQL statement with
independent aggregates, avoiding row multiplication across joins.

There is no Kafka or model call on this path. Historical scores, feature
snapshots and reasons come from the original decision. A healthy API can
serve stale results if ingestion stops. Check the consumer and broker separately.
