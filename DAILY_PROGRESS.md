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
