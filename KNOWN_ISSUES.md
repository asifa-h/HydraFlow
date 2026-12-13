# Known issues and limits

| Area | Evidence and impact | Next check |
|---|---|---|
| Disk capacity | C: had 6,464,716,800 bytes available before analytics verification on 9 December, then reached zero during the follow-up USGS fetch. After removing three rebuildable directories in the stopped rehearsal, 150,233,088 bytes remained at the next check. The API and Flink endpoints refused connections during that incident. On 12 December both recovered. The analytics run passed with the live services stopped, and both Flink jobs resumed after Trino stopped. | Inspect free space before adding service images or high-volume tests. Keep project data and avoid Docker-wide cleanup. |
| IMD | Anonymous request to the documented state rainfall API returned 401 and an API-key error. | Test authorized access once credentials are available. |
| NWDP | CWC rows include local acquisition times without offsets. Resource metadata labels the licence Other (Open) without a licence URL. | Preserve and flag the Asia/Kolkata assumption. Confirm terms and datum before redistributing extracts or comparing gauge elevations. |
| Forecast identity | Open-Meteo requests return valid times without issue times. A content digest distinguishes changed values for the same location, field and hour. | Add run-specific model metadata where the provider exposes it. |
| Revision and windows | A Flink worker restart can repeat at-least-once Kafka output. Seven-day deduplication has a finite horizon. Daily facts deduplicate by revision. | Test correction-aware sliding windows and a deployed dual-reader migration. |
| Scale | The new writer batches by topic, source, time and partition. Spark still lists all validated keys and rebuilds Gold when inputs change. | Benchmark larger catalogs, manifest indexing and partition-level Gold recomputation. Expiration is preview only. |
| Local availability | One broker, one task worker, one PostgreSQL instance and SQLite Airflow metadata. | The private KRaft test passed on one host. Verify cross-host failures and independent backups separately. |
| Source coverage | NWS measurements, forecast periods and alerts were ingested. Expanded USGS products and general file ingestion remain incomplete. The satellite path passed a synthetic fixture only. Real IMERG access is blocked. | Use DATA_SOURCE_CATALOG.md to distinguish per-product verification. |
| Research indicators | No official station thresholds or validated hazard calibration are supplied. | Surface uncertainty and require documented station-specific references. |

The Windows-mounted lab checkpoint timed out under traffic. The separate named-volume lab passed both loaded runs. Preserve the existing live checkpoint path until a savepoint migration has its own rehearsal. See [recovery evidence](BENCHMARK_RESULTS.md#sustained-load-on-12-december-2026).

## Acceptance limits on 13 December 2026

The fresh rehearsal began with 25,099,845,632 host bytes free. The earlier storage incident remains relevant because the independent volumes and raw input are deliberately retained. Monitor disk usage before another deployment.

The 250/s synthetic burst had p95 latency above eleven seconds and one failed checkpoint. PostgreSQL and MinIO interruption checks ran before publication. They did not exercise a mid-write failure. The primary broker, warehouse and scheduler still share one host. Quality uses a bounded post-publication check. The local dbt driver warned about certificate verification defaults. The optional native dbt lineage client rejected Trino. Artifact-based reporting works, with remaining gaps for Spark SQL and earlier ingestion edges.

The map dependency triggers a large Vite chunk warning. Repeated Maven shading of an existing build can warn about overlapping classes. The separately cloned checkout built successfully. See the [current engineering report](FINAL_ENGINEERING_REPORT.md) for the boundaries of each test.
