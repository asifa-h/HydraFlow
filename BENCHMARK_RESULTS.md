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
