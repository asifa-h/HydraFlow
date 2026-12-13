# Flink and event time

Flink keeps a running calculation as events arrive. HydraFlow uses separate JobManager and TaskManager processes. The coordinator schedules operators and coordinates checkpoints. The worker reads Kafka partitions, validates data and keeps keyed state.

Wire.java carries the original Kafka key, topic, partition and offset through validation. Validation.java routes contract failures to quarantine. StreamJob.java uses event identity and a seven-day TTL for deduplication. Observed measurements enter an hourly window. Forecasts and historical series can have distant timestamps, so the observation window receives just station observations.

Start with scripts/start-stream.ps1. Inspect the Flink UI on the configured loopback port. Checkpoint files live under .runtime/flink. Use reliability-lab/restart-worker.ps1 -EnableTest to interrupt the dedicated worker and require both a restoration and a subsequent successful checkpoint. When replay is enabled, the check verifies both jobs separately. The [measured transitions](../../BENCHMARK_RESULTS.md#two-job-worker-recovery-on-12-december-2026) show why RUNNING and the first completed checkpoint are different recovery milestones. An interrupted Kafka sink can repeat an acknowledged output. Downstream merges use revision identity.

Try a synthetic invalid unit and inspect hydro.dead-letter. Explain why a very high but possible water level passes validation. What closes an event-time window when a station goes silent? Compare a late reading, a duplicated revision and a corrected revision. As an exercise, implement a revision-aware sliding calculation and test the state after restoration. [Flink checkpoints](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/dev/datastream/fault-tolerance/checkpointing/)

### Exercise under load

Run the [load lab](../runbooks/load.md). Open the SQLite ledger and join output to ack by partition and offset. Write a query for event IDs whose validated output appeared twice after recovery. Explain why a Kafka sink can repeat those records despite the keyed TTL. Change the negative test to introduce an unexpected ID while keeping counts equal. Explain why a running JobManager alone cannot certify that every window task recovered.

## Observe the entire recovery

With the lab prerequisites in place, run the continuous test in [the load runbook](../runbooks/load.md). The JobManager coordinates state recovery, but source, keyed operators and sink must all resume. Compare checkpoints.latest.restored and completed with the vertices used by scripts/smoke-test.ps1. A named volume reduced a restore problem in the lab. Main savepoints still reside on the host mount.

**Independent exercise**

Build a parser for saved Flink job and checkpoint JSON. Make it reject an initializing window task, a missing checkpoint and a restored job with no subsequent completion. What can a checkpoint prove about a Kafka sink that may write a record twice?
