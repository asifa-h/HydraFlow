# Benchmark results

On 2026-12-06 the dedicated Flink worker restarted during a 316-input development run (291 API records, 25 simulator messages). Checkpoint 13 restored and checkpoint 14 completed within 31.679 seconds measured from restart invocation, polling every two seconds. The engine had 12 logical CPUs and 7.61 GiB. See reliability-lab/restart-worker.ps1. This measures worker recovery for one job; throughput and data-loss benchmarks are pending. The 1,000 events/s and 10 million rows in the specification are targets. Record dataset, seed, hardware, interval, retries, missing records, duplicate identities, p50/p95/p99 and peak memory with each measured run.

## Two-job worker recovery on 12 December 2026

At 17:07:53 UTC, `powershell -NoProfile -ExecutionPolicy Bypass -File .\reliability-lab\restart-worker.ps1` restarted the HydraFlow TaskManager. Both jobs were running and all three existing replay sessions were stopped. The check expected both jobs to restore from retained state and complete a newer checkpoint. The script polled the JobManager every two seconds and retained the transition log and checkpoint IDs in `.runtime/experiments` and `.runtime/recovery.json`.

| Job | Observed restarting | Observed running | Restored | New checkpoint | Checkpoint duration | Verified after |
|---|---:|---:|---:|---:|---:|---:|
| Live validation | 3.118 s | 11.222 s | 2524 | 2525 | 40 ms | 27.391 s |
| Isolated replay | 3.128 s | 11.233 s | 2294 | 2295 | 38 ms | 19.320 s |

The combined experiment passed in 27.404 seconds. Flink used the configured fixed-delay restart strategy. The live job's cumulative failed-checkpoint count rose from one to two. Replay stayed at zero. A post-recovery Prometheus sample reported zero pending and zero expired offsets across the monitored live groups. PostgreSQL returned 349 distinct event IDs in 349 rows.

The subsequent browser and provenance smoke matched the USGS water-level record at partition 2 offset 16. Replay session `8dbb4f33-c002-4a5e-8348-6b967bdfdd35` emitted two historical records with their original times and left live offsets unchanged. All six monitoring targets and 30 dashboard expressions passed their checks. This experiment measured recovery of an idle worker. Peak lag, delivery loss, throughput under load and end-to-end latency percentiles require a separately instrumented workload.

## Sustained load on 12 December 2026

Docker reported 12 CPUs and 8,173,273,088 bytes of memory. The host initially had 33,184,161,792 free bytes on C:. Each run used 64 synthetic rain sensors, 1,280-byte inputs, three partitions and a single worker. The probabilities were 5% duplicate, 4% invalid and 5% delayed. The burst case forced 65% of choices onto partition zero and produced twice the mean rate during the first half of each second. The actual partition totals were 7,655, 1,165 and 1,180. [Commands, definitions and delivery guarantees](docs/runbooks/load.md).

| Metric | Baseline | Continuous | Burst and skew |
|---|---:|---:|---:|
| Lab suffix | 4b0a488bd2 | 4e0fba0876 | 95fec2d791 |
| Seed | 42 | 42 | 113 |
| Target / measured producer per second | 100 / 99.85 | 100 / 100.013 | 250 / 252.941 |
| Acknowledged / committed input offsets | 1000 / 1000 | 6000 / 6000 | 10000 / 10000 |
| Duplicate inputs | 38 | 268 | 479 |
| Unique accepted / rejected | 918 / 44 | 5490 / 242 | 9095 / 426 |
| Physical validated / DLQ outputs | 918 / 44 | 6276 / 272 | 10364 / 486 |
| Duplicate primary outputs | 0 | 816 | 1329 |
| Delayed candidates / distinct side outputs | 53 / 48 | 311 / 311 | 509 / 508 |
| Missing / unexpected / coordinate errors | 0 / 0 / 0 | 0 / 0 / 0 | 0 / 0 / 0 |
| Peak / final committed lag | 694 / 0 | 2028 / 0 | 6250 / 0 |
| Acknowledged during observed interruption | n/a | 923 | 3093 |
| Restore / next checkpoint | n/a | 2 / 3 | 1 / 2 |
| Failed checkpoints during measurement | 0 | 0 | 1 |
| Last checkpoint duration in ms | 135 | 261 | 309 |
| All operators running / further drain in s | n/a | 9.756 / 2.068 | 13.425 / 1.031 |
| Unique outputs/s before / after recovery | 94.703 / n/a | 95.335 / 123.624 | 238.057 / 407.373 |
| First output p50 / p95 / p99 in ms | 149.053 / 308.689 / 674.546 | 117.481 / 7772.235 / 10094.238 | 119.064 / 11097.070 / 12263.848 |
| Peak sampled worker CPU / MiB | 62.71% / 408.3 | 508.22% / 435.8 | 447.81% / 440.6 |
| Probe archive objects / bytes | 1 / 1053936 | 2 / 7220994 | 3 / 11941543 |
| Spark receipt elapsed in s | 30.921 | 48.591 | 49.873 |
| Final records / missing / unexpected / repeated | 918 / 0 / 0 / 0 | 5490 / 0 / 0 / 0 | 9095 / 0 / 0 / 0 |

For the loaded runs the Silver snapshots were `5585217865678413679` and `2990082917111678969`. The lab reads all PostgreSQL rows from Spark's Silver publication. A primary key in the audit table rejects repetitions. Synthetic rows are excluded from real aggregation. This is evidence of idempotent publication under these two workloads. At-least-once streaming delivery was directly visible. These are single observations per configuration, with Docker CPU expressed relative to one core. The burst run completed its last emission early within the final second. Raw reports, ledgers and resource samples remain in the ignored experiment folders.

### Failures and limits

- The initial probe `0713369619` encountered NOT_COORDINATOR during group startup. A bounded readiness probe now waits for the new coordinator.
- Trial `8f853789fd` used a Windows bind mount and timed out with 4,622 offsets outstanding. The window task was still initializing while the job reported RUNNING. Moving the lab checkpoint directory to a Docker volume and checking each task resolved this in two subsequent trials. The live mount was preserved. This comparison does not isolate every cause of the slow restore.
- At 18:06:43.474 UTC the burst JobManager reported a checkpoint could not start because the source task was unavailable. The job subsequently checkpointed and drained. Startup also had an earlier trigger failure outside the measurement interval. The exact cause of the older idle run's failure could not be confirmed from the retained logs.
- In both loaded runs the independent consumer group split 2+1 partitions and recovered all three with offset 1 preserved. The outage probes recorded OperationalError for PostgreSQL and EndpointConnectionError for MinIO, then successful readiness reads and successful publication. These probes ran before loading. Higher sustained rates and larger datasets remain unverified.
