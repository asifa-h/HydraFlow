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
