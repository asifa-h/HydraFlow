# Pipeline monitoring

From a working HydraFlow checkout with a published batch, run the following in PowerShell.

```powershell
.\scripts\resume.ps1
.\scripts\start-monitoring.ps1
```

The second script initializes a random local Grafana password, starts the optional observability profile, samples project resources and checks Prometheus and both dashboards. Open [Grafana](http://127.0.0.1:13000/) as `hydra-admin` with the value of `HYDRA_GRAFANA_PASSWORD` in the checkout's ignored `.env`. The password initializes the Grafana data volume on first startup. The Prometheus [targets page](http://127.0.0.1:19090/targets) lists each scrape. Override the two ports with `HYDRA_GRAFANA_PORT` and `HYDRA_PROMETHEUS_PORT`. The exporter is internal to Compose.

The Pipeline health dashboard covers availability, broker throughput, live consumer lag, separate live and replay checkpoint histories, Airflow task states, Spark, storage and container usage. Source quality shows the four origins, ingestion and observation age, exception counts and measured delays. Every graph uses the provisioned Prometheus datasource.

## Operation

- Run `.\scripts\verify-monitoring.ps1` to verify six scrapes, compare the live job and revision totals with the API, test datasource health and execute every provisioned panel expression through Grafana.
- Run `.\scripts\sample-resources.ps1` for a single resource sample. Startup launches a hidden PowerShell watcher that samples approximately every 45 seconds and exits when the exporter stops. A file lock limits each checkout to one watcher. Each sample uses project-scoped Compose statistics, a read-only query inside the Airflow scheduler and the archiver's existing MinIO client. The watcher writes an atomic sample in `.runtime/monitoring`. A missing or 120-second-old sample marks the resources target down. Inspect the sampler logs in the same directory and rerun startup after a host reboot.
- To stop just monitoring, run `docker compose --profile '*' stop grafana prometheus exporter`. The project stop script also stops monitoring. Run the monitoring start script explicitly after resuming. Prometheus and Grafana keep their own volumes. Prometheus retains up to seven days with a 512 MB retention target.
- On a memory-constrained machine, schedule the Trino/dbt check separately. Monitor free host space before starting multiple optional profiles.

## Metric interpretation

| Signal | Measurement and limits |
|---|---|
| Throughput | Two-minute rate of partition log-end offsets for raw, validated, dead-letter and late topics. Raw topics can carry labeled synthetic input. This measures appends, including retries. |
| Lag | For each live group and topic, subtract the greater of the commit and earliest retained offset from the high watermark. Consumers with no commit start at the earliest retained position. Inspect `hydraflow_kafka_uncommitted_partitions` and `hydraflow_kafka_expired_offsets` separately. Replay has its own Flink status and checkpoint series. |
| Source | The last HTTP page duration includes retries. Terminal fetch failures come from timed manifests. Source run outcomes also include parsing, archival and publishing failures. Existing manifests retain their original fields. |
| Freshness | Age since last published ingestion and age of latest observed valid time are distinct. A historical sample can arrive today. Forecast-valid times do not measure source health. |
| Latency | Validation delay is the mean time from Java receipt to Flink validation over timed published rows. Publication delay is the largest real receipt-to-insert delay from the latest batch that added timed real records. It includes time waiting for batch execution. Old rows have no invented timings. |
| Batch | Elapsed time begins inside the Spark Python entry point and ends at receipt preparation. A database transaction commits the snapshot IDs, counts, timings and staged row publication. Repeated inputs can add zero rows. |
| Resources | Docker CPU uses 100% per core. Memory is the Docker usage estimate. Storage covers current MinIO object bytes and the PostgreSQL database. Bucket enumeration is designed for the bounded local demo. Airflow counts describe current task-instance states for the materialization DAG. |

## Verification on 12 December 2026

- The producer recorded USGS trace `aa61cca3-7bbd-4a94-91b8-915922c847e2`, two acknowledgements and a 1.2344828 s HTTP fetch. Live validation restored savepoint `savepoint-b64efa-3c446758ca47` and completed checkpoint 2445. Replay restored `savepoint-48a8fd-1c30ea95c811` and completed 2215. One live checkpoint failure was visible in the job's count.
- Batch `f5a96589-4dac-4f8c-b560-6fbc3eac6a12` added two revisions. Silver snapshot `7489646820200940297` and Gold snapshot `5825177350977540809` were returned by the provenance smoke. The browser inspected event `485a3fcc47d9172fd0315b190780ebfa794de0533d46dadda82a22a3d0df46fb`, originating at USGS feature `9fad4c3b-e8d7-4ba2-bfb7-35124f1e90f2`, raw water-level partition 2 offset 16. The new batch measured 28.8773 s elapsed, 0.2429845 s mean validation delay for timed USGS records and 41.874623 s maximum publication delay.
- Repeat batch `d3bfad5a-db72-4216-bfa8-a7a522d3e5f4` added zero revisions and recorded 25.6208 s elapsed. PostgreSQL returned 349 distinct event IDs in 349 rows, including 20 synthetic rows. The operational document table contained five dead letters, eight late events and twelve official alerts.
- The configuration passed promtool. Six targets were up and all 20 group/topic lag series summed to zero at sampling. The sampler observed 14 project containers using a combined 2,087,930,822 bytes at one scrape. Resource samples refreshed on successive reads. The scheduler query returned 15 successful tasks and zero failed tasks.
- Dashboard API access returned 401 without authentication. The authenticated datasource health check succeeded. All 18 pipeline and 12 source queries returned samples through the Grafana proxy. Headless Edge rendered six healthy scrapes and 329 real revisions. These figures describe a local sample. Subsequent load and lineage evidence is in the [engineering report](../../FINAL_ENGINEERING_REPORT.md).

### Primary restoration

The primary database retained exactly the same count, distinct count and ordered event ID fingerprint before and after the rehearsal, 351 / 351 / 2a422fa765b5ad5bc9dc3eb545c1ce4a. Validation restored 3207 and completed 3214 at observation. Replay restored 2975 and completed 2978. The USGS trace and two primary browser tests passed in the final smoke run. The monitoring test saw six healthy targets, 20 lag series and data from all 30 dashboard queries. The optional quality and Marquez services were stopped to conserve memory. Stored reports remained available. Primary CDC and real IMERG were unconfigured.
