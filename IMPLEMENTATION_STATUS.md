# Implementation status

## Evidence as of 6 December 2026

| Component | Status | Implemented files and dependencies | Execution and remaining work |
|---|---|---|---|
| Environment and isolation | VERIFIED | docker-compose.yml, compose.*.yml, scripts/init-local.ps1 | Java 17.0.12, Compose 5.8.1, Linux Engine 29.10.1, 12 CPUs and 7.61 GiB. Dedicated project, volumes and loopback listeners. |
| Open-Meteo forecast, archive and flood | VERIFIED | OpenMeteo.java, Ingestion.java, RunStore.java, Publisher.java | Java acknowledged 144 forecast, 144 historical and one flood event. Serving counts matched. Broader time ranges and model metadata remain. |
| USGS latest continuous | VERIFIED | Usgs.java, tests/end-to-end/provenance.py | Two observed revisions. The end-to-end check traced a gauge height back to an exact GeoJSON feature and Kafka offset. Daily aggregates and station discovery remain. |
| NWDP Tamil Nadu rainfall and Cauvery level | VERIFIED | Nwdp.java, docs/data-dictionary/measurement.md | Eight records from each product were published and found in PostgreSQL. Bounded DataStore pages. CSV/Excel import and comprehensive date coverage remain. |
| IMD / NWS / satellite | BLOCKED / IN PROGRESS / DEFERRED | DATA_SOURCE_CATALOG.md | IMD returned HTTP 401 without a key. NWS sample observation and alert endpoints responded; adapter implementation remains. NASA is optional. |
| Kafka and simulator | TESTED | infrastructure/kafka, Simulator.java | 16 topics, three partitions each. Seed 17 produced 25 messages in the initial run. Larger experiments, multi-broker failover and remaining simulator fault modes are pending. |
| Flink | TESTED | streaming/flink-jobs, compose.streaming.yml | Eight Java tests across both modules. Initial production of 311 validated and five DLQ records. Worker restart restored checkpoint 13 then completed 14. Sliding windows and audited corrections remain. |
| Archive, MinIO and Iceberg | VERIFIED | lakehouse/archive.py, batch/materialize.py, compose.storage.yml | Checksummed upstream bytes and Kafka positions verified. Spark wrote Iceberg Bronze, Silver and Gold on MinIO. Provenance passed again after stopping and resuming the project. |
| Spark and Airflow | VERIFIED | batch, orchestration/dags/materialize.py | Hourly DAG scheduled__2026-12-06T07:00:00+00:00 succeeded. Direct and scheduled runs kept event IDs unique. Later run 7545aae1-eb84-4a49-a76d-d87a0f8e2c24 included the Indian samples. |
| PostgreSQL, backend, frontend | VERIFIED | infrastructure/postgres, backend, frontend | PostgreSQL returned 327 rows across seven datasets including the simulator. API returned stored revisions. Headless Edge inspected the real gauge, map and batch table. Five UI views implemented. |
| Reliability and reproducibility | TESTED | reliability-lab, scripts/stop.ps1, scripts/resume.ps1, scripts/smoke-test.ps1 | Successful worker restart and full project stop/savepoint/resume with persistent data and successful smoke. Independent fresh-clone demo remains a distinct check. |
| Advanced engineering | DEFERRED | See docs/MASTER_SPEC.md sections 15–23 and 32 | Replay, Trino/dbt, Schema Registry, Prometheus/Grafana, CDC, OpenLineage, satellite, additional UI pages and broader reliability tests require individual implementation and verification. |

## Current verification boundary

The core source-to-browser path has runtime evidence. Individual rows marked VERIFIED cover only the operations described. The target portfolio is broader than this milestone. All SQL, schema evolution, performance, source-coverage and deployment claims require their own tests.

Execution records include Maven package/test, Docker Compose config/up/ps/logs, PowerShell ingest and run-batch, Airflow list-runs, SQL source counts, the provenance smoke test and the Playwright browser test. Raw responses, manifests and experiment output remain in the ignored .runtime directory. See BENCHMARK_RESULTS.md for measured quantities and DAILY_PROGRESS.md for chronology.
