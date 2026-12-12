# Known issues and limits

| Area | Evidence and impact | Next check |
|---|---|---|
| Disk capacity | C: had 6,464,716,800 bytes available before analytics verification on 9 December, then reached zero during the follow-up USGS fetch. After removing three rebuildable directories in the stopped rehearsal, 150,233,088 bytes remained at the next check. The API and Flink endpoints refused connections during that incident. On 12 December both recovered. The analytics run passed with the live services stopped, and both Flink jobs resumed after Trino stopped. | Inspect free space before adding service images or high-volume tests. Keep project data and avoid Docker-wide cleanup. |
| IMD | Anonymous request to the documented state rainfall API returned 401 and an API-key error. | Test authorized access once credentials are available. |
| NWDP | CWC rows include local acquisition times without offsets. Resource metadata labels the licence Other (Open) without a licence URL. | Preserve and flag the Asia/Kolkata assumption. Confirm terms and datum before redistributing extracts or comparing gauge elevations. |
| Forecast identity | Open-Meteo requests return valid times without issue times. A content digest distinguishes changed values for the same location, field and hour. | Add run-specific model metadata where the provider exposes it. |
| Revision and windows | A Flink worker restart can repeat at-least-once Kafka output. Seven-day deduplication has a finite horizon. Daily facts deduplicate by revision. | Test correction-aware sliding windows and extend schema evolution checks. |
| Scale | The development archiver writes one Kafka-coordinate object per record. Spark scans validated objects and merges new records in batch. | Benchmark small-file compaction, incremental scans and bounded asynchronous publication. Limit large tests to explicit experiments. |
| Local availability | One broker, one task worker, one PostgreSQL instance and SQLite Airflow metadata. | Verify replicated failure modes and independent backups on a larger deployment. |
| Source coverage | NWS measurements, forecast periods and alerts were ingested. Expanded USGS product coverage, file ingestion and satellite processing require additional implementation. | Use DATA_SOURCE_CATALOG.md to distinguish per-product verification. |
| Research indicators | No official station thresholds or validated hazard calibration are supplied. | Surface uncertainty and require documented station-specific references. |

The Windows-mounted lab checkpoint timed out under traffic. The separate named-volume lab passed both loaded runs. Preserve the existing live checkpoint path until a savepoint migration has its own rehearsal. See [recovery evidence](BENCHMARK_RESULTS.md#sustained-load-on-12-december-2026).
