# HydraFlow engineering report

13 December 2026 · Local acceptance on Windows 11 · [Implementation record](IMPLEMENTATION_STATUS.md) · [Measurements](BENCHMARK_RESULTS.md)

## A. Platform summary

HydraFlow makes environmental data traceable from the provider's response to the value displayed in the Control Center. The primary installation holds **331 real measurement revisions, 20 labeled synthetic revisions and 12 separate NWS alerts**. The real measurements comprise 28 observed, 159 forecast and 144 reanalysis revisions. Counts describe retained samples. A forecast for a location does not establish a gauge there.

The strongest reliability evidence comes from two interrupted runs with production continuing. They recovered 5,490 and 9,095 valid identities respectively in PostgreSQL. The stream repeated 816 and 1,329 primary outputs. Consumers must handle repeats.

## B. Architecture

The [flow diagram](README.md#verified-local-path) shows data movement. The [service contracts](docs/architecture/flows.md) and [compatibility matrix](COMPATIBILITY_MATRIX.md) identify owners and runtime versions. The following groups can run independently of other optional profiles.

| Service or process | Responsibility and boundary |
|---|---|
| Java adapters and simulator | Fetch bounded provider pages, preserve raw bytes and manifests, normalize measurements and acknowledge keyed sends. The simulator explicitly tags synthetic origin. |
| Kafka in KRaft mode | Holds partitioned topics, consumer offsets and replay traffic. The standard configuration has one combined controller and broker. |
| Flink JobManager and TaskManager | Schedule validation, quarantine, deduplication, event-time windows and a separate historical replay job. Savepoints and retained checkpoints carry state. |
| Archiver, MinIO and store initializer | Create the bucket and scoped access. Verify source hashes and persist broker envelopes in deterministic segments before committing offsets. |
| PostgreSQL and migration job | Maintain the Iceberg JDBC catalogue, staged and serving rows, unique revision keys, batch receipts, processed archive inventory, documents, replay and optional metadata. |
| Spark batch service and Airflow scheduler | Run a bounded Spark submission, read new validated objects, merge Iceberg tables and publish SQL facts. The scheduler invokes it hourly with a repeatable run ID. |
| Document and replay workers | Persist original alerts and quarantine records. Publish frozen session items into isolated replay topics under operator control. |
| FastAPI and React | Serve SQL facts and restricted report summaries. The frontend is built once and served on the API origin. The Engineering tab separates archived experiments from live endpoints. |
| Trino and dbt | Query the same Iceberg snapshots through a private SQL endpoint. Build and test derived marts separately from base tables. |
| Exporter, resource sampler, Prometheus and Grafana | Gather pipeline and project resource metrics, retain local time series and query them through an authenticated dashboard. |
| Apicurio, registry initializer and verifier | Persist versioned JSON contracts, check packaged schema equality, perform compatibility dry runs and validate supplied samples. Flink uses its bundled schema. |
| Connect, Debezium and CDC projection | Read PostgreSQL logical changes into three Kafka topics, persist history and current state, monitor slot health and record consumer heartbeats. Tested separately. |
| Marquez and instrumented runners | Store OpenLineage events from Airflow and Spark. Publication events and checked dbt artifacts supply further edges. The API reads reported datasets. |
| Great Expectations runner | Evaluate a consistent serving snapshot and store a report linked to the publication. The optional Airflow task runs after publication. |
| IMERG reader and satellite Spark job | Subset satellite grids, preserve the missing mask and units, write Parquet and merge a dedicated table. Only the isolated fixture was verified. |
| Private test projects | A deterministic generator, observer and ledger reconcile output. A separate three-node KRaft cluster exercises replication. Both keep synthetic state off the primary broker. |

## C. Verified capabilities

VERIFIED means an observed integration met a concrete acceptance check. TESTED means bounded tests passed. IMPLEMENTED describes code without the full runtime evidence. PARTIAL identifies missing coverage, BLOCKED identifies an external prerequisite and DEFERRED identifies work deliberately left for later.

| Capability | Status | Evidence and boundary |
|---|---|---|
| Real ingestion, Flink, raw storage, Iceberg, PostgreSQL and UI | VERIFIED | [Gauge walkthrough](PROJECT_WALKTHROUGH.md), scheduled publication, browser and restart checks. |
| Replay and isolation | VERIFIED | [Session controls and topic separation](docs/runbooks/replay.md). |
| Loaded worker recovery and final identity audit | VERIFIED | [Synthetic lab](docs/runbooks/load.md) at two configurations. At-least-once output was observed. |
| SQL analytics, quality, schema checks and monitoring | VERIFIED | [Analytics](docs/runbooks/analytics.md), [quality](docs/runbooks/quality.md), [compatibility](docs/runbooks/registry.md) and [monitoring](docs/runbooks/monitoring.md). Optional fields were rejected by registry policy. |
| Operational CDC and broker failover | VERIFIED | [Private CDC fixture](docs/runbooks/cdc.md) and [isolated KRaft run](BENCHMARK_RESULTS.md#three-broker-acceptance-on-13-december-2026). Primary logical replication stays disabled. |
| Lineage | PARTIAL | [20 jobs and 13 distinct dataset pairs](docs/runbooks/lineage.md). Some Spark statements lacked metadata. Native dbt wrapper failed on Trino. The adapter used four successful model executions from matching artifacts. Ingestion edges were never inferred. |
| Satellite transformations | TESTED | [Four synthetic cells, three valid, repeat merge preserved count](docs/runbooks/imerg.md). |
| Authorized satellite download and publication | IMPLEMENTED | File and download paths exist. Real publication remains unverified. |
| IMD and real IMERG access | BLOCKED | No valid IMD key, authorized Earthdata token or local granule. |
| Larger performance envelope and host failover | DEFERRED | Configurable rates are independent of the rates actually measured. |
| Shared deployment security | PARTIAL | Local review and bounded scans only. See section H. |

## D. Data sources

Primary inventory at the time of the audit. See the [source catalogue](DATA_SOURCE_CATALOG.md) for publisher links and source-specific terms. Counts exclude the separate clean checkout and synthetic load labs.

| Provider and dataset | Sample geography | Origin and retained count | Access, attribution and limits |
|---|---|---|---|
| Open-Meteo hourly weather | Chennai sampling point | Forecast 144 | Public noncommercial access. Credit Open-Meteo and contributing models. Issue time unavailable in the response. |
| Open-Meteo historical weather | Chennai, 1 December 2015 | Reanalysis 144 | Same access and attribution. Gridded historical model product. |
| Open-Meteo flood | Near Tiruchirappalli | Forecast 1 | Public modelled river discharge. Credit Open-Meteo and Copernicus EMS GloFAS. |
| USGS continuous gauge height and discharge | USGS-02292740, United States | Observed 8 | Public limited requests. Retain USGS attribution, original units and provisional flags. |
| CWC NWDP water level and rainfall | Bhavani Bridge and Ambasamudram, Tamil Nadu | Observed 8 + 8 | Public sample. Catalogue states Other (Open) without licence URL. Verify redistribution rights. Local timestamps assumed Asia/Kolkata. |
| NWS observations and forecast | KNYC and Central Park, New York | Observed 4, forecast 14 | Public with identifying User-Agent. Preserve NWS attribution, valid intervals and upstream terms. |
| NWS official alerts | New York | 12 upstream documents | Separate topic with expiry. Historical count says nothing about current active alerts. |
| HydraFlow simulator | Test sensors only | Synthetic 20 stored | Generated internally. Excluded from real aggregates. |
| NASA GPM IMERG Final V07B | Global grid, selected 2015 half-hour | 0 real | CMR discovery only. Earthdata and product authorization required. Cite product DOI and verify terms. |
| IMD state rainfall | India | 0 | Anonymous request returned 401. Verify product rights with authorized access. |

## E. Performance benchmarks

The Windows laptop has approximately 16 GB RAM. Docker reported 12 logical CPUs and 8,173,273,088 bytes. The tests used one worker, 64 synthetic sensors, 1,280-byte messages and three Kafka partitions. Target probabilities were 5% duplicate, 4% invalid and 5% delayed. The third run used a twofold burst and 65% skew. Its actual partition counts were 7,655, 1,165 and 1,180. These are individual observations. See [definitions and run IDs](BENCHMARK_RESULTS.md).

| Metric | Baseline | Continuous with interruption | Burst with interruption |
|---|---:|---:|---:|
| Target / measured producer per second | 100 / 99.852 | 100 / 100.013 | 250 / 252.941 |
| Unique primary outputs per second | 94.703 | 95.487 | 239.899 |
| First output p50 / p95 / p99, ms | 149.053 / 308.689 / 674.546 | 117.481 / 7,772.235 / 10,094.238 | 119.064 / 11,097.070 / 12,263.848 |
| Peak / final committed lag | 694 / 0 | 2,028 / 0 | 6,250 / 0 |
| Operators running / additional drain, s | No failure | 9.756 / 2.068 | 13.425 / 1.031 |
| Acknowledgements during interruption | — | 923 | 3,093 |
| Peak sampled worker CPU / MiB | 62.71% / 408.3 | 508.22% / 435.8 | 447.81% / 440.6 |
| Spark receipt elapsed, s | 30.921 | 48.591 | 49.873 |

CPU is relative to one core. The load lab used a probe writer and a real Spark publication. The archive comparison separately encoded 349 legacy envelopes from 1,160,437 bytes to 149,382 bytes in 13 in-memory gzip objects, with decoded equality. The live ledger later held 350 processed objects totaling 1,163,631 bytes. The unchanged scan fell from 349 objects in 26.809 s to zero in 14.562 s. One new 3,194-byte object produced two additional revisions in 31.196 s. The Silver rewrite changed ten active files to six and preserved all 351 rows in both comparison directions. Historic files were retained.

CDC snapshot latency was 3,094.33 ms. The station rename took 343.07 ms and the age configuration update took 320.54 ms. The source change after Connect restart took 725.44 ms. Timestamp-free tombstones have no measured propagation latency.

## F. Data integrity

| Outcome | Baseline | Continuous | Burst |
|---|---:|---:|---:|
| Acknowledged and committed inputs | 1,000 | 6,000 | 10,000 |
| Repeated inputs | 38 | 268 | 479 |
| Distinct inputs | 962 | 5,732 | 9,521 |
| Expected and observed unique valid IDs | 918 | 5,490 | 9,095 |
| Expected and observed unique rejected IDs | 44 | 242 | 426 |
| Delayed candidates / unique late-side IDs | 53 / 48 | 311 / 311 | 509 / 508 |
| Repeated primary stream outputs | 0 | 816 | 1,329 |
| Finalized revisions | 918 | 5,490 | 9,095 |
| Missing / unexpected / duplicate final IDs | 0 / 0 / 0 | 0 / 0 / 0 | 0 / 0 / 0 |

The ledger compared expected dispositions, broker coordinates and ID sets in both directions. A primary key rejected duplicate final identities. Late routing depends on watermark progress and supplements the main route. Upstream byte hashes, Kafka offsets, event IDs and snapshot references answer different questions. Iceberg and PostgreSQL commits remain separate. The smoke test checks a specific payload and snapshot metadata. It cannot prove the absence of all failures or an end-to-end exactly-once guarantee.

## G. Reliability

- The earlier two-job idle restart completed within 27.41 seconds. A live checkpoint failed during that interruption. Retained evidence did not identify the cause.
- Initial load startup hit NOT_COORDINATOR. Bounded coordinator readiness preceded the successful trials. A Windows bind-mounted checkpoint trial timed out with 4,622 outstanding offsets while a window task was initializing. The isolated lab changed to a shared named volume and verifies every task. The live state path was preserved.
- Both loaded runs restored from a completed checkpoint and completed a later one. The burst JobManager reported a failed trigger while the source was unavailable. Lag returned to zero. Its p95 latency exceeded eleven seconds.
- The independent consumer group split partitions 2+1, resumed with three partitions and retained offset 1. Controlled PostgreSQL and MinIO outages produced the expected connection errors, then successful reads and publication. The probes preceded publication. Interrupted distributed commits remain untested.
- Controlled local HTTP tests covered timeouts and rate limiting. The synthetic generator included malformed JSON, invalid units, unsupported versions and repeated IDs. [Schema dry runs](docs/runbooks/registry.md) left v1 intact.
- The independent replication experiment moved a partition leader from broker 1 to 2. ISR membership went from three to two to three. With two in sync the normal topic accepted writes and the stricter control rejected a write with code 19. All 11 successful identities were read in order. All three brokers shared one host.
- The CDC fixture persisted 12 history entries, ignored redelivery, reflected station and threshold edits, recovered Connect and retained delete markers. Three tombstones were seen. The check observed 16,184 retained WAL bytes, with an active reserved slot. Monitor slot retention before sustained operation.

## H. Security

[Review scope, evidence and operational requirements](docs/runbooks/security.md) include source access, process launches, SQL boundaries, read-only mounts, local port exposure, operator access and secret handling. Replay rejected an unauthenticated POST with 403. The API runs without Linux capabilities on a read-only root. The exporter does not receive the Docker socket. Report export omits raw ledgers and environment files.

The initial backend scan identified 12 advisories in two packages. The rebuilt set passed pip check and the repeat advisory scan. The frontend audit returned zero. No credential was identified by the redacted Git scan. These checks do not cover every image, Java dependency or operating-system package. The browser has local read access and trusted operators control Docker. Shared deployment requires TLS, identity and topic authorization, network segmentation, secret rotation, continuous dependency scanning, retention controls and tested independent backups.

## I. Reproducibility

The [isolated rehearsal](docs/runbooks/rehearsal.md) used a local Git clone of f5431f2 on the same host. It generated new credentials, a dedicated network, independent volumes and five loopback ports starting at 28500. Existing package caches and Docker images were available. The test bootstrapped Maven and Spark connectors, ran npm ci and built the UI. It did not copy the primary data. This was a clean project test on a prepared development host.

- Six API products acknowledged 307 measurements. The seeded simulator sent 25 messages. The archiver recorded 680 Kafka envelopes across 27 objects, including multiple stages. Spark published 327 distinct revisions, including 20 synthetic. Airflow's scheduled run succeeded at 08:05:35 UTC.
- The USGS trace at partition 2 offset 0, both browser tests and the same 327 distinct identities survived stop and resume. The MD5 of ordered event IDs was 2dcb304a99d340c8f5efb5a957af5391 on both reads. This fingerprint checks identity persistence. The payload test independently verified one provider response and its broker bytes.
- [Fresh warehouse analytics](BENCHMARK_RESULTS.md#independent-warehouse-queries-on-13-december-2026) reconciled 327 Silver revisions and 307 Gold samples. dbt passed 13 build checks, 10 selected incremental checks, source freshness and documentation generation. Nine Trino queries ran. All rehearsal services stopped, retaining their volumes.
- The final local checks included Maven verification with 9 tests, 10 Python unit tests, 3 ledger tests, Ruff critical checks, PostgreSQL migration parsing, PowerShell parsing and three Compose configurations. An incremental Maven shade run warned about overlapping classes. The unmodified fresh checkout built and ran successfully. These were local runs. Hosted CI was not executed.

### Primary restoration

The primary database retained exactly the same count, distinct count and ordered event ID fingerprint before and after the rehearsal, 351 / 351 / 2a422fa765b5ad5bc9dc3eb545c1ce4a. Validation restored 3207 and completed 3214 at observation. Replay restored 2975 and completed 2978. The USGS trace and two primary browser tests passed in the final smoke run. The monitoring test saw six healthy targets, 20 lag series and data from all 30 dashboard queries. The optional quality and Marquez services were stopped to conserve memory. Stored reports remained available. Primary CDC and real IMERG were unconfigured.

## J. Final limitations

HydraFlow is a verified local portfolio project for environmental data engineering. It has no emergency warning authority, independent production audit, multi-host resilience or calibrated hazard thresholds. Historical samples and forecasts are unsuitable as a substitute for current station observations. An unknown assessment must stay unknown when datum, age or official reference data are missing.

The default installation uses one broker, one Flink worker, one PostgreSQL instance, local object storage and a sequential scheduler. Deduplication has a finite horizon. The ledger still lists object keys, changed inputs can rebuild Gold, and quality validation is post-publication with a 50,000-row local cap. The separately loaded map bundle exceeds the Vite size guideline. Lab throughput and recovery times do not establish service objectives.

## K. Remaining work

1. Obtain authorized IMD access and a real IMERG granule. Verify provider conventions, mask, units, limits, coverage and publishing rights before reporting real satellite coverage.
2. Extend lineage to earlier boundaries using actual events, improve Spark SQL coverage and retest native dbt support when compatible. Exercise CDC with a planned WAL migration and downtime budget before enabling it on the primary database.
3. On a larger deployment, test longer 500/s and 1,000/s traffic, larger datasets, mid-write outages, independent host failures and backup restoration. Record memory, lag and latency distributions over repeated trials.
4. Benchmark manifest indexing, partition-aware Gold changes and safe snapshot retention. Test a correction-aware window and a versioned contract rollout. Review station data and source rights before adding indicators or redistributing extracts.
5. Close the remaining shared-deployment security gaps in section H before any network exposure.
