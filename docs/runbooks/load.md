# Recovery under continuous ingestion

Run from the project root after building the Java reactor, the project services image and the Spark connectors with the normal setup. No public provider is contacted. Keep enough disk space for the broker, ledger, checkpoints and warehouse.

```powershell
docker compose --profile '*' build api
.\reliability-lab\run-load.ps1 -EnableTest
.\reliability-lab\run-load.ps1 -EnableTest -Rate 100 -Duration 60 -FailAfter 16 -Outages
.\reliability-lab\run-load.ps1 -EnableTest -Rate 250 -Count 10000 -Skew 65 -Burst 2 -Seed 113 -FailAfter 13
```

Each invocation creates a fresh hydraflow-lab project with private credentials, isolated volumes and an internal Docker network. There are no exposed ports. The runner only restarts its own TaskManager. The optional outage probes stop their own PostgreSQL and MinIO in turn, expect a connection failure, restart the service and repeat the query. These are availability probes before publication. They do not establish in-flight transaction safety. Services stop at the end. Volumes, experiment credentials and the results directory are retained. No Docker control socket is available to the application.

## Controls

- Use either `-Count` (1 to 10,000,000) or `-Duration` in seconds. The generator uses the rate and requested duration to derive a record count. At 1,000/s a ten-million-record workload takes over two hours before recovery and finalization. Large runs require a larger machine and adjusted timeouts, broker retention and Flink memory. Only the runs in [the benchmark log](../../BENCHMARK_RESULTS.md) have measured results.
- `-Sensors` sets cardinality. `-Rate` sets mean target messages per second. `-Burst 2` concentrates a second of traffic in its first half. `-Skew` sets the percentage forced onto partition zero. Otherwise sequences rotate across three partitions. Transport duplicates keep the original partition.
- `-Bytes` specifies the serialized envelope length, padded with JSON whitespace. `-Duplicates`, `-Invalid`, `-Late` set mutually exclusive percentages sampled with `-Seed`. IDs hash experiment name, seed and original sequence. A rerun uses a fresh experiment name so IDs cannot collide. Ingestion timestamps are real UTC dispatch times. All sensors and the fixed January 2020 event clock are synthetic.
- Invalid examples include a truncated envelope, wrong unit and unsupported version. A late candidate is three hours old. Watermarks can be uninitialized or still behind that event after recovery. A valid record survives in the main output whether or not the window also emits a late side record. Compare both counters. Only the isolated Flink deployment enables synthetic windows.
- `-FailAfter` is a minimum number of seconds from start, with zero disabling interruption. The probe requires a new checkpoint, committed input and increasing valid output before requesting a restart. It requires an observed interruption, a restore at least as recent as the baseline, all operators running, new traffic processed before producer completion, a newer checkpoint and zero final lag.

## Interpreting the evidence

See `.runtime/experiments/hydraflow-lab*/`. The source ledger is `ledger.sqlite`. Its ack table stores the identity, sequence, send and acknowledgement times, partition, offset, disposition and payload hash. The output table records every audited sink occurrence and its source coordinate. The expected, missing and first_seen views separate physical delivery from logical identity. Stream reports include bounded discrepancy samples. Compare both directions using set difference. The negative tests deliberately replace a missing record with a duplicate.

Latency is nearest-rank wall-clock time from first producer send to first observation at the independent Kafka output reader, including poll delays. It includes valid and DLQ routes. It excludes Spark. Rates count first observed unique IDs over each interval, including catch-up traffic. Consumer progress is the sum of committed next offsets on a fresh untruncated source topic, not a counter of physical rereads. Lag uses broker high watermarks minus those offsets. Sampling is approximately once per second, so checkpoint-based lag can remain positive after all outputs are visible. Drain time starts at the first all-operators-running sample and ends once every earlier input identity has appeared on the correct route. Timestamps are observations at polling resolution.

The separate rebalance probe splits three partitions between two members, closes one, and verifies the survivor takes all partitions with the committed position intact. The probe batches validated Kafka output envelopes into lab-only MinIO JSON Lines objects and runs the existing Spark job. It compares the full set of served synthetic IDs with accepted IDs and checks the published snapshot receipt. The synthetic rows belong in Silver and are excluded from the real-only Gold aggregation. This path tests Spark and serving independently of the live per-message archiver. No automatic broker offset reset or live data mutation is involved.

## Delivery boundaries

| Boundary | Guarantee and verification |
|---|---|
| Producer to Kafka | Idempotent producer, all in-sync replicas acknowledge. A single broker gives no replica failover. Application retries can repeat an ID. |
| Kafka to Flink | Recovery uses checkpointed source positions and keyed state. Committed group positions are monitored separately. |
| Flink to Kafka | At least once. Valid IDs use a seven-day state TTL. Restoring an earlier checkpoint can re-emit records already written to the sink. DLQ records can repeat too. |
| Archive to Iceberg | Bronze merges by Kafka coordinates. Silver merges by event ID. Compare finalized IDs separately from intermediate counts. |
| Spark to PostgreSQL | The serving transaction inserts distinct event IDs with a primary key and records both snapshots. There is no single atomic transaction spanning Kafka, Iceberg and PostgreSQL. |

To investigate a timeout, inspect progress.json, the sampled checkpoint history, stats.txt and the lab JobManager logs. A RUNNING job can still have initializing tasks. Check for an advancing completed checkpoint and new output. The first Windows bind-mounted recovery timed out. The lab now uses a shared named volume for checkpoint state. Never redirect an existing live restore pointer to an empty volume.

## Using the results

After successful runs execute `.\scripts\export-reports.ps1` in the original checkout. Refresh Engineering to view reconciled scalar results. This deliberately excludes failed runs. Retain each failure in the experiment directory and summarize it separately in BENCHMARK_RESULTS.md. A missing report has no inferred performance value.

## Larger installation configuration for evaluation

For a larger host, use separate stateful brokers and a controller quorum, with replication factor 3, minimum ISR 2 and producer acknowledgements set to all. The isolated replication YAML demonstrates these settings on one host. Use distinct failure domains, authenticated listeners and a planned offset migration before moving a primary stream. Persist Flink checkpoints in shared durable storage. Increase partition count and operator parallelism together after checking key skew, state restore cost and sink capacity. Configure the scheduler with an external metadata database and place the catalogue, storage and backups on independently recoverable infrastructure.

A proposed larger test host has 32 GiB RAM, 16 logical cores and at least 100 GiB free for test state. This is an unverified planning assumption. The runner checks a 6 GiB reserve plus ten times the count times payload bytes plus overhead. Recheck broker retention, the 420 MiB probe limit, local SQLite ledger, Spark driver limit and deadlines before increasing count. Begin with the recorded 100/s and 250/s workloads. Candidate commands for a separate capacity trial follow.

```powershell
.\reliability-lab\run-load.ps1 -EnableTest -Rate 500 -Count 100000 -FailAfter 60
.\reliability-lab\run-load.ps1 -EnableTest -Rate 1000 -Count 100000 -FailAfter 35
```

Proceed to a million records only after the first two runs close with zero final differences and adequate headroom. Ten million at 1,000/s requires 10,000 seconds of generation alone. No throughput or recovery result is claimed for these sizes.
