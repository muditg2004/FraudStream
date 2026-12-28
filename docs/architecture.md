# FraudStream architecture

**At-least-once processing with idempotent database effects.** There is no distributed exactly-once transaction across PostgreSQL and Kafka. The distinction matters at three boundaries below: a database commit, a dead-letter acknowledgment and a source offset commit.

## A. Components and deployment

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

Compose runs a combined KRaft controller and broker and a PostgreSQL server. The topics job creates or checks `transactions.v1` (three partitions) and `transactions.dlq.v1` (one), each with one replica. Auto-creation is disabled. The stream, detect and app profiles select producer, consumer and API. The API needs only PostgreSQL.

| Client | Kafka | PostgreSQL | HTTP |
|---|---|---|---|
| Host defaults | 127.0.0.1:9092 | 127.0.0.1:5432 | 127.0.0.1:8000 |
| Compose network | kafka:29092 | postgres:5432 | api:8000 |

Use [.env.example](../.env.example) for settings. Keep the local password private. Host environment overrides can change Compose interpolation. Consumers mount MODEL_DIR read-only at `/models`. Keep model, group, topics and rule settings consistent across workers. The producer checks delivery callbacks separately from queue acceptance. Only [validated event data](event-contract.md) leaves the simulator.

## B. Successful processing

```mermaid
sequenceDiagram
    participant P as Producer
    participant K as Kafka
    participant C as Consumer
    participant D as PostgreSQL
    P->>K: Publish JSON keyed by account_id
    K-->>P: Delivery callback
    K-->>C: Poll returns partition p and offset n
    C->>C: Check assignment and validate payload and key
    C->>D: Begin and reserve transaction UUID
    C->>D: Lock account and aggregate history
    D-->>C: Observed features
    C->>C: Predict and apply hybrid-v1
    C->>D: Write effects and commit
    D-->>C: Durable result
    C->>C: Recheck ownership
    C->>K: Synchronous commit of p at n + 1
    K-->>C: Verify exact next position
```

With stable partitioning the UTF-8 account key keeps one account on one partition. The log orders appends within that partition. Multiple publishers, clock skew and rebalances preclude a global event-time order. Changing partition count can remap accounts.

Each member of `fraud-detector-v1` processes sequentially. Three partitions permit up to three active readers in that group. Assignment callbacks track ownership without committing. Loss stops the instance. Automatic commits and offset storage are disabled. An ambiguous or mismatched commit response stops processing. See [record handling](processing-flow.md).

## C. State and time

```mermaid
flowchart TD
    R[New UUID reserved] --> S[Insert account state if absent]
    S --> L[Lock account row FOR UPDATE]
    L --> H[Aggregate earlier observed events for this account]
    H --> B[Velocity, spending ratio and device familiarity]
    R --> M[Transaction fields for ML]
    M --> J[Apply hybrid policy under lock]
    B --> J
    J --> W[Save assessment and optional alert]
    W --> T[Advance maximum if newer and commit]
```

The branches show data dependencies. The [processor](../src/fraudstream/consumer/service.py) actually calls inference after the history query. READ COMMITTED gives the query a fresh snapshot after lock acquisition. It excludes the current UUID and all equal or later event times. Five-minute and hourly windows include their lower bound. The mean and device check use all eligible history. A long account history can be expensive.

Live events use UTC at generation. Seeded replay with a fixed start steps by 100 ms. Database processing timestamps are separate. An event earlier than the locked maximum is marked late. It receives its own assessment without moving the maximum backward or revising previous decisions. See [features](feature-contract.md) and [policy](scoring-policy.md).

[Alembic](../migrations/versions/6e50888bd605_foundation.py) owns the four application tables. The entire new-event path shares one transaction.

| Table | Invariant |
|---|---|
| transactions | UUID primary key, positive BIGINT paise, indexes on account/time and processing time |
| account_state | One primary key per account and a maximum event time, associated by account ID |
| risk_assessments | Shared transaction primary and foreign key, bounded scores, version fields, JSONB snapshot and reasons |
| fraud_alerts | Alert UUID and unique assessment reference, indexed by level and creation time. The policy creates one for MEDIUM or HIGH |

## D. Duplicate and conflict

```mermaid
flowchart TD
    I[UUID collision] --> E{Stored event exists?}
    E -->|No| S[Stop unresolved]
    E -->|Yes| P{All validated fields equal?}
    P -->|No| Q[CONFLICT dead letter]
    P -->|Yes| V{Stored effects consistent?}
    V -->|No| S
    V -->|Yes| A[Confirm duplicate without new writes or inference]
    A --> C[Check ownership and commit next offset]
```

INSERT ON CONFLICT waits for a competing reservation to resolve. Verification checks the assessment, snapshot, threshold flag, account maximum and alert presence, level and reasons. Processing metadata is outside payload equality. Missing state is an internal failure.

## E. Permanent input rejection

```mermaid
sequenceDiagram
    participant K as Source partition
    participant C as Consumer
    participant Q as DLQ
    K-->>C: Invalid event at n
    C->>Q: Send bounded metadata keyed by rejection UUID
    alt Successful delivery callback
        Q-->>C: Acknowledged
        C->>K: Check ownership then commit n + 1
    else Error or unknown delivery
        C->>C: Stop without source commit
    end
```

Missing values, encoding, JSON, schema, key problems and conflicting transaction IDs qualify. No raw payload is copied. A crash after delivery can repeat the [dead letter](dlq-contract.md) with the same source-coordinate UUID. Inference and consistency errors never take this path.

## F. Crash after commit

```mermaid
sequenceDiagram
    participant C as First worker
    participant D as PostgreSQL
    participant K as Kafka
    participant R as Restarted worker
    C->>D: Commit effects for n
    Note over C,K: Worker exits before committing n + 1
    R->>K: Resume same group
    K-->>R: Redeliver n
    R->>D: Reserve UUID and verify existing effects
    D-->>R: Complete duplicate
    R->>K: Commit n + 1 if still assigned
```

A failed database attempt releases its session. Selected transient failures permit fresh attempts with interruptible backoff, four attempts by default and a 15-second retry-start budget. An ambiguous database commit can resolve as a duplicate. Exhaustion or unexpected errors stop the worker. Fix the cause and restart manually. An ambiguous Kafka commit can instead resume past the record. See [recovery evidence and limits](failure-recovery.md).

## G. Offline training and independent evaluation

```mermaid
flowchart LR
    T[Training population] --> F[Fit candidate pipelines]
    F --> V[Select by validation AP then choose F1 cutoff]
    X[Validation population] --> V
    V --> M[Frozen pipeline and threshold]
    M --> E[Held-out evaluation]
    Y[Test population] --> E
    M --> P[Production Processor in isolated PostgreSQL replay]
    N[Three fresh populations] -->|events only| P
    P --> D[Persisted decisions]
    D --> J[Join by transaction UUID]
    N -->|offline labels only| J
    J --> R[Paired method comparisons]
```

Training needs neither Kafka nor PostgreSQL. The [shared extractor](../src/fraudstream/features/transaction.py) fixes input order. One Predictor loads a trusted local bundle per consumer. The [M7 evaluation](hybrid-evaluation.md) uses a separate database and bypasses Kafka. Its independent stream demonstration checks transport and persistence separately.

## H. Historical reads

```mermaid
sequenceDiagram
    participant U as Client
    participant A as FastAPI
    participant D as PostgreSQL
    U->>A: GET with filters and optional cursor
    A->>A: Validate request and cursor binding
    A->>D: Read committed rows using request session
    D-->>A: Stored decision or page or aggregates
    A-->>U: Validated JSON response
```

The application owns one engine per lifespan unless injected. API connections default to read-only transactions. Transaction lists join assessments, alert pages start from alerts and detail lookups expose a missing required assessment as an error. Timestamp and UUID keysets handle ties. Statistics use one statement with independent aggregates. See [API contract](api-contract.md).

Liveness needs no external I/O. Readiness checks the revision and mapped columns. Neither measures consumer freshness. Historical reads need no broker or model. JSON application logs allowlist context. Never put payloads or credentials in messages.

Named volumes preserve local data across normal shutdown. Retention, a single replica, one database, plaintext links and unauthenticated reads limit recovery and deployment. No failover or public access controls are provided.
