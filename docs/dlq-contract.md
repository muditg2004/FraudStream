# Dead letters v1

One JSON object per rejected source record goes to `transactions.dlq.v1`
(DEAD_LETTER_TOPIC, one partition). The UTF-8 key is the rejection UUID.
All fields are required. Extra fields are forbidden.

| Field | Meaning |
| --- | --- |
| schema_version | Integer 1 |
| rejection_id | UUIDv5 with URL namespace and name `urn:fraudstream:rejection:{topic}:{partition}:{offset}` |
| source_topic | Original Kafka topic name |
| source_partition, source_offset | Nonnegative integers at the rejected record |
| rejected_at | UTC timestamp for this attempt |
| code, description | Fixed pair from the table below |
| payload_size | Original byte length, zero for absent or empty |
| payload_sha256 | Lowercase hex digest of the exact bytes, null only for absent payload |
| transaction_id | UUID from a validated transaction on key or conflict errors, otherwise null |

| Code | Description |
| --- | --- |
| MISSING_PAYLOAD | Missing payload |
| UTF8 | Invalid UTF-8 |
| JSON | Malformed JSON |
| SCHEMA | Invalid transaction schema |
| MISSING_KEY | Missing account key |
| KEY | Account key mismatch |
| CONFLICT | Conflicting transaction identifier |

No original value, account key, headers or exception text are copied.
The digest allows comparison with retained bytes. It cannot recover them.
Restrict access to the topic because identifiers and hashes can link records.

The consumer uses an idempotent producer with acks=all, at most five
in-flight requests per connection and a 10,000-message client queue.
It submits one rejection at a time. Queue-full handling polls in 50 ms
slices within the delivery budget. Only a successful callback permits
a synchronous source offset commit. An enqueue failure, callback error or
missing confirmation stops processing. An unresolved send may still arrive.

Kafka publication and source commit are separate. A crash between them
can publish another copy with the same ID and a different rejection time.
Deduplicate within one cluster and topic lifetime. Recreating topics or
copying coordinates across clusters can reuse IDs. A new source offset has
a new ID even for identical bytes. There is no automatic redrive.
