# Data quality

A validity check answers whether a record satisfies its contract. Scientific plausibility, freshness and accuracy require different evidence.

Coordinates and units can fail hard. An unusually high reading can be genuine. A negative water level can be valid relative to its reference datum.

## Follow the implementation

Read streaming/flink-jobs/src/main/java/io/hydraflow/stream/Validation.java and schemas/json/environment-v1.json. route records the original Kafka coordinates on validation failure. A stale observation is flagged. Provisional source qualifiers remain attached.

Run `.\scripts\verify-registry.ps1 -Samples` on a populated checkout. Compare relaxing a required property with changing an ID from a string to an integer. Which existing messages does the new reader reject? Review [the compatibility checks](../runbooks/registry.md).

## Run an experiment

```powershell
docker compose --profile '*' exec kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server kafka:9092 --topic hydro.dead-letter --from-beginning --max-messages 1
```

Compare a null measurement with a valid negative gauge reading and identify the rejection reason.

## Debugging and recovery

Malformed data should advance through quarantine. A dependency or serialization failure should surface as an operational failure.

## Interview, exercise and assessment

Can one overall quality score prove accuracy? Accuracy requires a suitable reference and measurement context. Create tests for zero precipitation, missing precipitation and an extreme positive value. To check your answer, identify the input, durable output and failure boundary using a concrete project record. Use the chapter number in LEARNING_ROADMAP.md to place this exercise in the sequence.

[Official reference](https://json-schema.org/understanding-json-schema/)

Follow [the batch checks](../runbooks/quality.md) from XCom to the transaction and report. Write a negative test combining a duplicate canonical key with valid event IDs. Explain how a locally readable event can still be rejected during registry migration.
