# Transaction v1

The producer uses `account_id` exactly as the Kafka key (UTF-8). The value is UTF-8 JSON.
The simulation ID and synthetic label stay offline. No Kafka headers are added.
Replaying a simulation reuses transaction IDs. See [simulation](simulation.md).
All fields are required. Unknown fields, including ground-truth labels, are rejected.

```json
{
  "schema_version": 1,
  "transaction_id": "b9a73a41-201a-4d51-a789-7b842f81ac02",
  "account_id": "ACC-000124",
  "event_time": "2026-12-25T18:00:00Z",
  "amount_minor": 125000,
  "currency": "INR",
  "merchant_id": "MER-0042",
  "merchant_category": "electronics",
  "channel": "online",
  "country": "IN",
  "device_id": "DEV-0082"
}
```

- Version is integer 1. Transaction ID is a UUID.
- Account, merchant and device IDs each contain 1–64 non-whitespace characters.
  U+0000 is forbidden in all three because PostgreSQL text cannot store it.
  Such events follow the SCHEMA dead-letter path before any database write.
- Use an ISO 8601 timestamp with T and Z or an explicit offset. Serialization normalizes to UTC.
- Amount is an integer from 1 through 9223372036854775807 paise. Currency is INR.
- Channels are `online`, `pos` and `atm`.
- Categories are `electronics`, `groceries`, `travel`, `dining` and `other`.
- Country uses two uppercase ASCII letters. Only the format is checked.

Use `TransactionEvent.model_validate_json(data)` to parse and `event.model_dump_json()`
for compact, deterministic output in declaration order.

## Consumer rejection

The Kafka key must equal the UTF-8 bytes of account_id. Missing payloads,
encoding, JSON, schema and key errors and conflicting reuse of a transaction
UUID follow the [dead-letter contract](dlq-contract.md). A matching UUID and
identical validated content require complete persisted effects before
acknowledgment. A missing assessment or inconsistent snapshot stops processing.
The version remains 1 and the partition key remains account_id.
