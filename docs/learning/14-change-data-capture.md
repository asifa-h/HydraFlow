# Change data capture

CDC captures changes in a database transaction log. HydraFlow plans to use it for station configuration and threshold history.

A PostgreSQL replication slot retains WAL. Debezium tracks offsets and emits table change records; deletes may include tombstones.

## Follow the implementation

Read docs/architecture/flows.md and infrastructure/kafka/topics.sh. The Kafka topic list reserves CDC destinations. Publishing source measurements uses the independent Java ingestion path.

## Run an experiment

```powershell
Get-Content infrastructure/kafka/topics.sh
```

Identify the source of truth for a station threshold and the key a consumer would upsert.

## Debugging and recovery

An inactive replication slot can retain disk-intensive WAL. Bound retention and monitor connector progress before enabling logical replication.

## Interview, exercise and assessment

How can a feedback loop arise? A consumer writing back into its own captured table can produce another change. Design insert, update and delete tests for a station activation record. To check your answer, identify the input, durable output and failure boundary using a concrete project record. Use the chapter number in LEARNING_ROADMAP.md to place this exercise in the sequence.

[Official reference](https://debezium.io/documentation/reference/stable/connectors/postgresql.html)
