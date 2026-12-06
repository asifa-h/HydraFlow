# Observability

Logs describe individual events, metrics count changes over time, and traces connect work across boundaries.

A source trace links manifest and record. Broker lag measures offsets. Checkpoint metrics show recovery progress. The user interface reads committed data.

## Follow the implementation

Read BENCHMARK_RESULTS.md, scripts/verify.ps1 and reliability-lab/restart-worker.ps1. The recovery script requires a restored checkpoint and a later completed checkpoint. Docker stats samples memory outside the application.

## Run an experiment

```powershell
docker compose --profile '*' stats --no-stream
```

Compare a healthy service, an empty result and stale data. Each state needs a different user-facing explanation.

## Debugging and recovery

An HTTP 200 from liveness cannot establish that fresh measurements reach PostgreSQL. Check the complete path.

## Interview, exercise and assessment

Why avoid event IDs as metric labels? They create a growing number of time series. Define counters for accepted, quarantined and late records using low-cardinality labels. To check your answer, identify the input, durable output and failure boundary using a concrete project record. Use the chapter number in LEARNING_ROADMAP.md to place this exercise in the sequence.

[Official reference](https://prometheus.io/docs/practices/instrumentation/)
