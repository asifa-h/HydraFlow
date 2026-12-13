# Observability

Logs describe individual events, metrics count changes over time, and traces connect work across boundaries.

A source trace links manifest and record. Broker lag measures offsets. Checkpoint metrics show recovery progress. The user interface reads committed data.

## Follow the implementation

Read [the monitoring runbook](../runbooks/monitoring.md), monitoring/exporter.py and scripts/sample-resources.ps1. The exporter reads broker offsets without joining consumer groups. Compare the two Flink checkpoint series with the job-level REST responses. The host watcher samples only the active project's containers.

## Run an experiment

```powershell
.\scripts\start-monitoring.ps1
.\scripts\verify-monitoring.ps1
```

Compare a healthy service, an empty result and stale data. Each state needs a different user-facing explanation.

## Debugging and recovery

An HTTP 200 from liveness cannot establish that fresh measurements reach PostgreSQL. Check the complete path.

## Interview, exercise and assessment

Why avoid event IDs as metric labels? They create a growing number of time series. Define counters for accepted, quarantined and late records using low-cardinality labels. To check your answer, identify the input, durable output and failure boundary using a concrete project record. Use the chapter number in LEARNING_ROADMAP.md to place this exercise in the sequence.

[Official reference](https://prometheus.io/docs/practices/instrumentation/)

## Verify what a dashboard means

Run scripts/start-monitoring.ps1 after restoring the core. scripts/sample-resources.ps1 reads project CPU and memory on the host. monitoring/exporter.py reads those samples, broker offsets and service statistics. scripts/verify-monitoring.ps1 queries Prometheus and the authenticated Grafana proxy. Check the sampler timestamp when a panel is blank.

**Independent exercise**

Write a PromQL expression for maximum committed lag by group. Pair it with a separate missing-target check and test against an empty response. How can a checkpoint-driven offset commit make lag appear high while downstream records continue arriving?
