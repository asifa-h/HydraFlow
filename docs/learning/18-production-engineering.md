# Production engineering

Reliable operation requires controlled changes, isolation, recovery evidence and explicit ownership.

Bound network exposure and permissions. Assume transient failures. Verify a restart before promising availability and distinguish a single-node demo from replicated service.

## Follow the implementation

Read docs/runbooks/local.md, scripts/stop.ps1, scripts/resume.ps1 and COMPATIBILITY_MATRIX.md. stop requests a persistent savepoint. resume restarts the project and exercises provenance. init-local generates credentials for isolated roles.

## Run an experiment

```powershell
docker compose --profile '*' config --quiet
```

Measure the time from worker loss until a restored checkpoint completes. Keep the hardware envelope with the result.

## Debugging and recovery

One local volume is a single point of failure. Test backups separately from container restarts.

## Interview, exercise and assessment

Does idempotent Kafka publishing deliver end-to-end exactly once? External sink and retry boundaries need independent evidence. Write a restore plan for losing the catalogue while retaining all object data. To check your answer, identify the input, durable output and failure boundary using a concrete project record. Use the chapter number in LEARNING_ROADMAP.md to place this exercise in the sequence.

[Official reference](https://kafka.apache.org/44/operations/)

## Verify an installation independently

Review scripts/rehearse.ps1 and [the security review](../runbooks/security.md). Select unused ports with -BasePort and reserve enough memory for the temporary stack. Compare the SQL identity fingerprint before and after a savepoint restart. The separate synthetic load tests measure behavior with traffic. A clean restart alone cannot establish availability.

**Independent exercise**

Implement a read-only assertion for an observed Docker inventory. Reject a shared project volume, an externally bound admin endpoint and an unhealthy worker. Then test an API request without an operator credential and require HTTP 403. Which failure would a simple process check miss?
