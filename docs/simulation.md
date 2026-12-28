# Synthetic transaction streaming

## Run locally

Follow the [README setup](../README.md) first. Keep the shared .env file
including its PostgreSQL settings. The producer reads KAFKA_BOOTSTRAP_SERVERS,
TRANSACTION_TOPIC and LOG_LEVEL through Settings. No extra environment
variables are required. Pass simulation options on the command line.

From the repository root in PowerShell, run a reproducible finite example.

```powershell
.\.venv\Scripts\python.exe -m fraudstream.producer --count 1000 --accounts 200 --tps 250 --seed 42 --simulation-id demo --start 2026-12-25T18:00:00Z
```

Start a fresh continuous simulation and stop with Ctrl+C.

```powershell
.\.venv\Scripts\python.exe -m fraudstream.producer --continuous --tps 20 --anomaly-rate 0.1
```

## Run in Docker

The optional stream profile is activated when targeting producer. Compose
waits for the healthy broker and successful topics job. Host clients use
127.0.0.1:9092 and containers use kafka:29092. Use the same options in either
environment. Rebuild the image after source changes.

```powershell
docker compose build producer
docker compose run --rm producer --count 100 --tps 50
docker compose run -d --name fraudstream-live producer --continuous --tps 20
docker stop -t 20 fraudstream-live
docker logs fraudstream-live
docker rm fraudstream-live
```

| Argument | Default | Meaning |
| --- | --- | --- |
| --count | 100 | Positive integer, mutually exclusive with --continuous |
| --continuous | off | Run until interrupted or publication fails |
| --tps | 10 | Target publications per second, 0.01 through 100000 |
| --accounts | 100 | Population size, 1 through 1000000 |
| --seed | random | Nonnegative integer for the private random generator |
| --simulation-id | fresh UUID | 1–128 non-whitespace characters |
| --start | omitted (live) | Supply ISO 8601 with T and timezone for deterministic event time |
| --anomaly-rate | 0.05 | Per-event probability from 0 through 1 |

## Data and replay

Each draw selects an account uniformly. Its first appearance establishes a
typical spend of 10000–250000 paise, a preferred channel and a preferred category.
Accounts retain those preferences and have two possible device IDs. Merchants
come from a fictional pool per category. All events use INR and IN.

Amounts use lognormal variation around the profile, clipped to 1–5000000 paise.
Anomalous samples shift the log amount upward by 0.85 and more frequently
resample channel, category and device. Both groups share the same possible
values. The observed proportion fluctuates. These assumptions are for teaching
and have no calibration to banking data. There is no real identity or payment data.

Use the same Python 3.12 environment, generator version, seed, population,
anomaly rate, start and simulation ID to reproduce the sequence including labels.
UUIDv5 derives a namespace from the simulation ID. Each account index has an
opaque UUID in that namespace, shared by its account and device identifiers.
The raw simulation ID stays offline. Independent runs default to new namespaces
so that even identical seeds produce separate account histories.

Transaction IDs depend only on the namespace and zero-based sequence number.
Exact replay intentionally repeats those IDs and payloads. Reusing the ID with
a different seed, start, population or anomaly probability can attach different
events to the same transaction IDs and mix account histories. This also applies
to restarting live runs with a fixed ID. No registry prevents these conflicts.
Choose a fresh ID for every independent population.

Finite and continuous runs both support two clocks.

- **Live** runs omit `--start`. Each event reads current UTC at generation.
  Queueing and broker delays can separate generation from acknowledgment.
- **Replay** runs supply `--start`. Event zero uses that UTC instant and each
  subsequent event advances 100 simulated milliseconds. Replay can lead or
  lag wall time. Changing `--tps` leaves replay timestamps unchanged.

Both modes pace publication using monotonic deadlines. Catch-up bursts are
possible after backpressure.

The Python simulator yields a Sample containing event and anomalous. During streaming the label stays in memory. The separate offline
hybrid evaluation retains labels locally for analysis. The publisher receives only the TransactionEvent for
serialization. The producer writes no dataset.

## Delivery and shutdown

The UTF-8 account ID keys the UTF-8 JSON value on transactions.v1 by default.
A stable partition count and consistent partitioner keep equal keys together.
One idempotent producer preserves per-account order. There is no global order
across partitions. Changing partition count can remap accounts.

The client requests all in-sync replica acknowledgments, allows five requests in
flight, retries up to ten times with 100 ms initial backoff and bounds delivery
at 10 seconds. A 5 ms linger allows batching. The local queue holds up to
10000 messages. A full queue is polled for up to two seconds. Failure stops
generation and triggers a bounded drain. Idempotence protects broker retries
within a producer session. Restarts, explicit replays and ambiguous acknowledgments
after outages can still require downstream deduplication by transaction ID.

SIGINT or SIGTERM stops generation and allows up to 12 seconds to flush.
Lifecycle logs go to stderr. The final JSON on stdout reports generated events,
locally queued events, successful delivery callbacks (acknowledged), enqueue or
delivery failures (failed), unresolved messages (undelivered), elapsed seconds
including the drain and acknowledgments per elapsed second. The first event
is immediate, so short runs can exceed the requested average. A clean interruption
sets interrupted to true. Failed or unresolved publication exits nonzero.
A zero exit after interruption covers only the generated prefix.
