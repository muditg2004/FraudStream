# FraudStream technical interview guide

Use the [walkthrough](demo-guide.md) to verify these answers. Source paths below are relative to [src/fraudstream](../src/fraudstream/). Proposed improvements are explicitly hypothetical.

## A. Project overview

**1. What question does the system answer?** Given a simulated transaction and what was known about its account at that moment, which risk level did the policy assign and why? The stored assessment makes that decision inspectable after more events arrive.

**2. What does an alert mean?** The policy assigned MEDIUM or HIGH. It is a review signal. Only the simulator supplies offline anomaly labels, so alert counts cannot measure confirmed fraud.

**3. What is the most useful engineering demonstration?** Replay a fixed batch and compare Kafka positions with database counts. The log grows while validated duplicates leave the original assessments untouched.

**4. Which experiments answer different questions?** The 511-record run tests transport and persistence. The 9,000-event comparison measures detection against offline labels. Mixing their denominators would turn operational counts into misleading performance claims.

## B. End-to-end processing

**5. What crosses Kafka?** `producer/simulation.py` creates a Sample. Only its validated event becomes a JSON value, keyed by UTF-8 account ID. The anomaly flag stays offline.

**6. How do clocks work?** Without a start time the generator reads UTC. A fixed start advances event time 100 ms per event. Publication pacing uses a separate monotonic clock. PostgreSQL supplies processing timestamps.

**7. Why use integer amounts?** Paise fit the event's strict positive integer contract and the database BIGINT. Numeric strings, booleans and fractional amounts are rejected before persistence. Historical ratios use Decimal arithmetic.

**8. Where is a successful record resolved?** `consumer/service.py` exits its database transaction before returning. `consumer/stream.py` checks ownership and commits the exact next partition position. A database success can survive a Kafka failure.

## C. Files and responsibilities

**9. Where would you trace a malformed message?** Start with `common/events.py` for the schema and `consumer/dead_letter.py` for decoding and key checks. Follow `consumer/stream.py` for acknowledgment. A NUL in a text identifier fails schema validation before PostgreSQL.

**10. Where is retry policy separated from business logic?** `consumer/recovery.py` classifies exceptions and schedules another attempt. `consumer/service.py` owns the individual transaction, so a retry never reuses a failed session.

**11. How would you trace a score?** Follow `features/transaction.py` into `detection/inference.py` and `features/history.py` into `detection/policy.py`. One path estimates anomaly likelihood and the other evaluates account behavior.

**12. Which files define persistence?** `database/models.py` maps tables and constraints. [The migration](../migrations/versions/6e50888bd605_foundation.py) creates them. `database/session.py` configures engines and session factories for distinct workloads.

## D. Kafka fundamentals

**13. Why Kafka instead of RabbitMQ?** A partitioned retained log fits the demonstration of keyed ordering, consumer-group positions and replay. RabbitMQ also offers stream capabilities. This repository tests Kafka only and establishes no comparative throughput advantage.

**14. Why partition by account ID?** A stable partitioner and partition count keep related records on one log. This reduces concurrent account work, though hot accounts can skew load and partition expansion can change placement.

**15. What happens to a fourth consumer?** With three source partitions and four members of the same group, at least one member has no partition after stabilization. Another group would have independent offsets.

**16. What does a committed offset mean?** It is the next position for a specific group, topic and partition. After resolving offset 41, the consumer commits 42. Summed positions can include replays and rejections.

**17. What does producer idempotence cover?** It suppresses duplicate broker writes from producer retries within a session. An intentional second publication still appends records. Delivery callbacks in `producer/publisher.py` distinguish broker acknowledgment from enqueue success.

## E. Stateful processing

**18. Why PostgreSQL for history?** It supports the historical aggregate, row locks, durable decisions and uniqueness in one transaction. The cost is a database round trip and potentially long account scans for each event.

**19. Why exclude equal timestamps?** Neither event is demonstrably earlier by event time. A strict less-than predicate avoids using arrival order to invent temporal precedence. The query also excludes the reserved UUID.

**20. What happens to late input?** The locked maximum marks earlier arrivals as late. Only already observed records strictly earlier than the incoming time inform its assessment. The maximum never regresses and prior decisions remain unchanged.

**21. Which windows are used?** Five-minute and hourly counts include the lower bound and exclude the current instant. The hourly amount is a sum. Mean amount and device familiarity use all eligible history, so a one-hour cache alone would change semantics.

## F. Transactions and concurrency

**22. Why lock accounts if Kafka partitions by account?** Rebalances and overlapping workers can still race. SELECT FOR UPDATE serializes account transitions. The following READ COMMITTED statement can see the previous holder's committed writes.

**23. How are concurrent duplicates handled?** A unique transaction UUID and INSERT ON CONFLICT resolve competing reservations. A losing attempt compares the stored event and checks durable effects before accepting a replay.

**24. How does a conflict differ from corruption?** A stored UUID with differing validated content yields CONFLICT. An equal event missing a required assessment or matching alert means internal inconsistency. The latter stops processing for investigation.

**25. What rolls back together?** The reservation, account update, assessment and optional alert share a transaction. The assessment's transaction key and unique alert reference constrain repeated effects. The source offset lives outside that transaction.

## G. Machine learning

**26. How is leakage controlled?** `ml/data.py` creates disjoint account populations in chronological splits. Pipelines fit only on training. Validation chooses the candidate and cutoff before held-out scoring. Labels never enter the production processor.

**27. Why logistic regression?** On the original recipe unweighted logistic achieved validation AP 0.09099, ahead of balanced logistic and both forests. `ml/evaluation.py` uses candidate order within 0.0001 of the best AP. A small demo can select differently.

**28. How was the threshold selected?** Maximize validation F1 over observed score thresholds and choose the largest threshold on a tie. The original cutoff was 0.07292862986252742. There is no validated financial cost model behind it.

**29. Why is accuracy misleading?** On M7, predicting ordinary for every event gives 98.34% accuracy while missing all 149 anomalies. Precision, recall, AP and alert volume reveal the review burden.

**30. What causes training-serving skew?** Feature order, units, encoding or library changes can alter predictions. Shared extraction, fitted preprocessing, class-1 lookup and `ml/artifact.py` compatibility checks reduce those risks. A checksum identifies bytes but cannot establish trust.

## H. Behavioral rules

**31. How does hybrid-v1 combine signals?** Strong behavioral evidence or ordinary evidence plus an ML positive yields HIGH. One ordinary signal alone or ML alone yields MEDIUM. Neither yields LOW. The ordinal scores are 1, 0.5 and 0.

**32. What happens at cold start?** Spending and novelty require five prior observations by default. Velocity has its own threshold. The ML signal remains available. INSUFFICIENT_HISTORY explains missing context.

**33. Why did velocity dominate?** Each 3,000-event replay spans 299.9 seconds. Every eligible earlier event fits within five minutes. All 6,750 sufficiently observed events met the default velocity count.

**34. Did hybrid improve detection?** Recall rose from 7.38% to 75.17%, but precision fell from 7.59% to 1.65%. The extra 101 detections cost 6,543 additional false positives. ROC-AUC fell from 0.72989 to 0.49900. These are paired synthetic observations.

## I. Reliability

**35. Why database first?** Committing the source first could leave a failed write behind a saved position. Database first allows replay to verify the original effects after a crash.

**36. What if the database commit response disappears?** A classified transient failure can retry the same UUID in a fresh transaction. A committed first attempt follows duplicate verification. An uncommitted attempt can reserve the UUID again.

**37. Which failures belong in the DLQ?** Permanent input failures only. A successful callback permits source acknowledgment. Failure or uncertain delivery stops the instance. Repeated sends for one source coordinate have the same rejection UUID.

**38. Why avoid an exactly-once claim?** Independent commits leave replay windows. Database uniqueness protects business effects but a DLQ message can repeat. Retention and intact storage are also prerequisites for recovery.

**39. When do retries end?** Defaults allow four total attempts with 250, 500 and 1,000 ms waits and a 15-second budget for starting retries. Shutdown interrupts backoff. A running operation can outlast the budget. Exhaustion requires manual recovery.

## J. REST design

**40. Why persist explanations?** Recomputing against today's history could change an old decision. `api/queries.py` retrieves stored evidence, model identity and reasons without running a predictor. Rule evidence does not explain learned coefficients.

**41. How does pagination handle ties?** `api/pagination.py` binds a timestamp and UUID to a list type and normalized filters. The pair gives stable ordering for equal timestamps. Separate requests do not share a database snapshot.

**42. Can readiness pass during a broker outage?** Yes. `api/main.py` checks database revision and mapped columns. Liveness only checks the process. Monitor the group separately for freshness.

## K. Testing and reproducibility

**43. Which failures were actually demonstrated?** The [recovery exercise](failure-recovery.md) killed a child at the commit boundary and stopped local services. Integration tests also inject lost responses around real commits. Simulated response loss does not establish multi-broker failover.

**44. What makes a replay exact?** Keep generator version, simulation namespace, seed, population, anomaly rate and UTC start fixed. Transaction IDs depend on namespace and index. Reusing only the namespace can create conflicting payloads.

**45. How does CI avoid requiring a private binary?** Integration fixtures train temporary trusted models and use disposable databases and topics. The workflow checks JUnit for integration skips. The full frozen experiment stays outside normal CI.

## L. Limits and proposed improvements

**46. How would you scale it?** Measure partition skew, lock waits and aggregate cost first. More partitions could enable more readers with a migration plan for key placement. Incremental history would need parity tests for late events and lifetime features.

**47. How would you improve the simulator?** Predefine arrival distributions, ordinary bursts and anomaly-specific patterns. Reserve new populations and compare policies at a fixed review budget. The current generator does not explicitly tie bursts to labels.

**48. What prevents production deployment?** Single-replica storage, plaintext services, unauthenticated reads and manual recovery leave operational risks. A production proposal would need security controls, redundancy, monitoring, recovery drills and independent real-world validation. None is established by this demo.
