# Daily progress

## 6 December 2026

1. Inspected the empty Git worktree, started Docker Desktop, inventoried existing projects and checked host port conflicts. Recorded 12 Docker CPUs and 7.61 GiB. The original experimental Kafka container was stopped.
2. Started the independent KRaft broker. Java archived four external responses and received 291 acknowledgements. Kafka readback of hydro.water-level.raw partition 2 offset 0 retained the USGS provisional flag and the original 1.68 ft value.
3. Pinned Flink 1.20.5 after checking available official images. Fixed a Jackson core/databind mismatch exposed by a failing test and the first deployment. The rebuilt reactor passed eight tests.
4. Flink processed 316 initial inputs into 311 validated and five rejected records. The dedicated worker restart restored checkpoint 13 and completed checkpoint 14 in 31.679 seconds.
5. Verified four upstream responses and manifests in MinIO. Spark queried and committed three Iceberg layers. PostgreSQL served 291 real and 20 synthetic revisions. The hourly Airflow DAG completed successfully.
6. A headless Edge test exercised the actual overview, event inspector, map and snapshot table. The provenance check matched one API record to exact source bytes, an upstream USGS feature, a broker position and snapshot files.
7. Stopped the full project after Flink generated a savepoint. Resumed it and passed the source provenance smoke using preserved volumes.
8. Verified NWDP DataStore fields and licence metadata for two Tamil Nadu products. Java published eight CWC rainfall records and eight water levels. Spark materialized them and PostgreSQL returned 327 total revisions, including 307 real revisions. IMD returned HTTP 401 without an API key. The NWS returned a sample station observation and an official alert.

## 9 December 2026

1. Restored live and replay Flink jobs from distinct retained checkpoints after Docker startup. Added per-job recovery pointers and checked their paths against completed on-disk checkpoints.
2. Spark and Trino now share Iceberg JDBC catalog schema V1. Against the initial 345 revisions, four dbt models and nine tests passed. The unchanged incremental branch passed all ten nodes, model docs generated, and all nine SQL examples ran.
3. Recovered from a full C: drive and retried USGS. Java acknowledged two real revisions. The new batch published 347 revisions. Trino reconciled 327 real logical samples in Gold. dbt merged two new rows, then zero on repeat. Source provenance and headless Edge passed on the new gauge record.
4. Recorded the host capacity incident and individual check outcomes in [the analytics runbook](docs/runbooks/analytics.md). Removed only generated npm/Maven build output in the stopped rehearsal and the redundant cached Maven installer ZIP. The main Maven installation and raw project data were retained.
5. The isolated retry of `scripts/verify-analytics.ps1` completed on the 347-revision batch with 13 of 13 build nodes, 10 of 10 repeat nodes, a passing freshness check, and all nine analytical queries. Stopped Trino after verification.

## 12 December 2026

1. Recovered through `powershell -NoProfile -ExecutionPolicy Bypass -File .\scripts\resume.ps1`. The JobManager reported live checkpoint 2390 restored and 2402 completed, with one checkpoint failure. Replay restored 2166 and completed 2175.
2. `scripts/smoke-test.ps1 -Browser` matched USGS feature `de4c1c7e-0c61-4698-bd30-c8716bbdfa49`, raw partition 2 offset 15, Silver snapshot `4784166869804347570` and Gold snapshot `6579092905299886218`. Edge passed. The API returned 347 revisions across nine datasets, including 20 synthetic revisions.
3. The replay integration check passed session `df0a0068-5fe7-4c4b-bcd4-e238ed75607a` with two records from 2015-12-01 00:00 and 01:00 UTC and unchanged live offsets. Six Python unit tests and Ruff checks E9, F63, F7 and F82 passed in a disposable service container.
4. Tested the updated reactor (eight Java tests), clean stop and savepoint recovery of both jobs, new timing fields, the 349-row source-to-browser smoke and an unchanged Spark rerun. The repeat added zero revisions. All 30 Grafana panel queries returned data through the authenticated proxy. [Monitoring evidence](docs/runbooks/monitoring.md#verification-on-12-december-2026).
5. Verified Apicurio 3.4.0 with dedicated PostgreSQL storage and two versioned JSON contracts. Restarted the registry and ran `scripts/verify-registry.ps1 -Samples`. The checker accepted both compatible changes, rejected both breaking changes, preserved one version per artifact, and validated 349 measurements and 12 agency alerts.
6. Restarted the shared project worker with both Flink jobs running and no active replay session. Both jobs completed a new checkpoint after restoration. The combined check passed in 27.404 seconds. The post-recovery browser, provenance, replay isolation and all monitoring checks passed. [Recovery report](BENCHMARK_RESULTS.md#two-job-worker-recovery-on-12-december-2026).
7. Ran analytics with live services stopped. Trino reconciled 349 Silver revisions and 329 real samples in Gold. dbt merged two rows, then zero on repeat. All 13 build nodes, 10 repeat nodes, the freshness check and nine SQL examples passed. Stopped Trino, resumed both jobs from their savepoints and verified both dashboards. [Snapshot IDs and checks](docs/runbooks/analytics.md#verification-on-12-december-2026).
8. After the analytics window, the registry again accepted 349 measurement samples and 12 alerts and rejected both breaking changes. The smoke test matched USGS feature `9fad4c3b-e8d7-4ba2-bfb7-35124f1e90f2` to event `485a3fcc47d9172fd0315b190780ebfa794de0533d46dadda82a22a3d0df46fb` on `hydro.water-level.raw` partition 2, offset 16 and both published snapshots. The Edge event inspector test passed in 1.3 seconds, 3.1 seconds including startup.

### Sustained recovery

Verified the private recovery profile with 1,000 baseline messages, 6,000 continuous messages and 10,000 burst messages. The initial coordinator readiness and Windows checkpoint problems are recorded with the [benchmark evidence](BENCHMARK_RESULTS.md#sustained-load-on-12-december-2026). All three final ID comparisons passed. Nine JVM tests passed, including a local HTTP timeout followed by 429 and success. Three Python harness tests passed, including simultaneous loss and duplication. PostgreSQL and MinIO outage probes recovered. All lab services stopped with their storage retained.

### PostgreSQL CDC

Verified an isolated snapshot, metadata changes, threshold freshness propagation, exact-coordinate retry, connector restart, deletes and tombstones. The consumer API read a running task, an active logical slot and 12 history entries. Stopped the test profile. [Coordinate and latency evidence](docs/runbooks/cdc.md).

## 13 December 2026

1. After Docker Desktop restarted, resumed validation from checkpoint 2979 and replay from 2747. Both reached the next checkpoint. The scheduled Airflow run for 04:00 UTC succeeded.
2. Verified Marquez persistence after a restart. The native dbt wrapper failed on Trino after 13 successful build nodes. The artifact adapter published four verified model runs. The graph check counted 20 jobs and 13 distinct completed dataset pairs. [Run evidence](docs/runbooks/lineage.md).

3. Verified archive readiness, a legacy USGS smoke and a new USGS smoke after the storage upgrade. Accepted 351 unique revisions including 20 synthetic. The repeated batch scanned zero objects and the next change scanned one. Dry-run orphan checks found zero candidates. Silver file compaction passed a two-way EXCEPT ALL comparison.

4. Ran the independent Airflow quality task against 351 rows with 20 passing expectations and a separate freshness warning. Verified both JSON readers, 351 measurements and 12 alerts. Recorded rejected optional field additions under the existing compatibility rule.

5. Confirmed an IMERG Final V07B granule using NASA CMR. The project has no Earthdata token or matching file. An explicitly synthetic HDF5 subset passed scaling, missing-value, half-hour depth and Parquet checks. Offline Spark verified four unique cells through two merges and an area-weighted summary. [Access and fixture scope](docs/runbooks/imerg.md).

6. Verified leadership movement, minimum-ISR rejection, replica rejoin and exact readback of eleven synthetic records in the independent three-node lab. Stopped all three test brokers.

## Local hardening on 13 December 2026

TESTED the [security and operations controls](docs/runbooks/security.md). Both Compose models rendered. Smoke required active operators and completed checkpoints on live and replay, then verified USGS-02292740 partition 2 offset 17 through the serving snapshots. Rebuilt reader returned CSP and HTTP 403 for a tokenless replay request. No leaks found in the 15-commit Git scan. Backend Python advisory findings fell from 12 to zero in that scan. Java, OS and optional images have no equivalent clearance.

## Control Center integration on 13 December 2026

VERIFIED frontend/src/Engineering.tsx with backend/api.py, scripts/export-reports.ps1 and scripts/verify-registry.ps1 -Samples. The first registry rerun failed during API replacement. The retry verified 351 measurements and 12 documents. Three reconciled experiments, 350 processed objects, two quality reports and 20 Marquez jobs were visible through the API. Primary CDC and satellite were unconfigured. TypeScript and Vite passed with a map chunk warning. Both Playwright tests passed in 15.1 s, including mobile navigation and an interrupted request. See [Engineering](docs/images/engineering.png).

## Clean installation and restart on 13 December 2026

VERIFIED scripts/rehearse.ps1 at f5431f2 on Windows with Docker 29.10.1, Compose 5.8.1, 12 CPUs and 8,173,273,088 bytes of Docker memory. Host free space before the pause was 25,099,845,632 bytes. The local Git clone used hydraflow-fresh58f56324, separate generated credentials, a project network, independent volumes and ports 28500 through 28504. Docker images and the host package caches were available. The script bootstrapped Maven, checked Spark dependencies and ran npm ci. Nine Java tests passed.

The six public products acknowledged 307 records. The simulator acknowledged 25. The archived envelopes arrived in groups of 500 and 180 across 20 and seven objects respectively. Spark published 307 real and 20 synthetic revisions. Airflow run scheduled__2026-12-13T07:00:00+00:00 succeeded from 08:05:18.818028 to 08:05:35.398356 UTC. Receipt 82148026-9d3b-58c8-a7d0-a2baeb8d4c40 referenced Silver 49872829224581532 and Gold 1925636799980011444.

The validation job resumed from savepoint-e4bd30-f8e21c53943d. Count, distinct count and MD5 of the ordered event IDs agreed before and after restart at 327 / 327 / 2dcb304a99d340c8f5efb5a957af5391. The USGS test traced c6c990a2ddf3a086edef2a0b8aa238046ed1b9aa762db02d07841daa2b158901 at partition 2 offset 0 both times. Two Edge tests passed before the restart in 15.0 s and again in 14.8 s with optional services absent. Local evidence is in .runtime/rehearsal-output.log.

## Final local regression on 13 December 2026

VERIFIED on the original checkout. Before and after the rehearsal, the primary count, distinct count and ordered-ID fingerprint were 351 / 351 / 2a422fa765b5ad5bc9dc3eb545c1ce4a. Validation restored from savepoint-81cfc6-e906e796b002 and advanced from 3207 to 3214 at inspection. Replay restored from savepoint-407731-09250c2308d8 and advanced from 2975 to 2978. The worker heartbeat was online. The API returned 350 processed archive objects, three reconciled runs and two registry results. Quality was stopped with two reports available. Marquez was stopped, and primary CDC and satellite were unconfigured.

scripts/smoke-test.ps1 -Browser verified the USGS payload and both Edge tests passed in 22.8 s. The monitoring verification reported six healthy targets, 20 lag series, 18 of 18 pipeline and 12 of 12 source queries populated. Maven offline verify passed nine tests. Ruff critical checks, Python unittest discovery (10 unit and three ledger tests), SQL syntax and schema checks, three Compose models, script parsing and npm audit passed. The clean warehouse independently passed the 13-node build, ten selected incremental checks, freshness, documentation and nine analytical queries. See [acceptance report](FINAL_ENGINEERING_REPORT.md) and [benchmark evidence](BENCHMARK_RESULTS.md). Local execution only. No publication.
