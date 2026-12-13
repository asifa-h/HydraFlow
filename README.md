# HydraFlow

HydraFlow is a local environmental data engineering platform for research and decision support. It preserves source responses, validates Kafka events with Flink, stores revisions in Iceberg and serves committed measurements through PostgreSQL, FastAPI and a React control center. It has no official emergency-warning authority.

Environmental records differ in units, timestamps, identifiers and revision policies. HydraFlow retains those differences so that a researcher can trace a displayed value to a provider response and distinguish field observations, forecasts, reanalysis and synthetic tests.

![HydraFlow control center showing actual stored measurements](docs/images/control-center.png)

[Engineering report](FINAL_ENGINEERING_REPORT.md) · [Fresh installation evidence](docs/runbooks/rehearsal.md) · [Learning roadmap](LEARNING_ROADMAP.md)

## Verified local path

```mermaid
flowchart LR
  S["Open-Meteo · USGS · CWC NWDP · NWS"] --> J[Java adapters]
  J --> R["Raw response + manifest"]
  J --> K["Kafka KRaft"]
  K --> F["Flink validation and state"]
  F --> V["Validated, late and DLQ topics"]
  K --> A[Archiver]
  V --> A
  R --> A
  A --> M["MinIO Bronze"]
  M --> P["Spark · Iceberg · Parquet"]
  O["Airflow hourly DAG"] --> P
  P --> G["PostgreSQL serving"]
  P --> Q["Trino · dbt quality models"]
  G --> B[FastAPI]
  B --> U["React control center"]
  O -. optional .-> X["Great Expectations"]
  X --> G
  O -. lineage .-> L["Marquez"]
  P -. lineage .-> L
  Q -. dbt artifacts .-> L
  L --> B
  G -. configuration tables .-> D["Optional Debezium"]
  D --> C["CDC topics and projection"]
  C --> G
  K -. offsets .-> E["Monitoring exporter"]
  E --> T["Prometheus and Grafana"]
```

The Java producer ingests eight measurement products from four providers and a separate stream of official NWS alerts. Verified samples include Chennai hourly forecasts, Chennai reanalysis for 1 December 2015, modelled daily river discharge near Tiruchirappalli, USGS gauge height and discharge, CWC Tamil Nadu rainfall and Cauvery river levels. Station metadata comes from the provider. The eight manually configured city coordinates are sampling locations.

On 13 December 2026, PostgreSQL held **331 real measurement revisions and 20 labeled synthetic revisions** across nine datasets. Twelve upstream NWS alerts were stored separately. The hourly Airflow materialization succeeded. After a controlled worker restart both live validation and replay restored their own state and completed new checkpoints within 27.41 seconds. These figures describe a bounded laptop run. [Evidence and limitations](IMPLEMENTATION_STATUS.md) · [Benchmark record](BENCHMARK_RESULTS.md)

The verified stack uses Java 17, Kafka 4.4.0, Flink 1.20.5, Spark 3.5.7, Iceberg 1.8.1, MinIO, PostgreSQL 16, Airflow 2.10.5, FastAPI and React. The [compatibility matrix](COMPATIBILITY_MATRIX.md) lists the optional runtime versions.

## Run on Windows

Use PowerShell from the repository root with a JDK 17 installation, Node and npm, Docker Desktop using Linux containers, Git and Edge. Maven is installed into the ignored .tools directory with a checksum check. The complete demo downloads pinned images and Maven artifacts and needs network access to the data providers. The verified Docker allocation was 7.61 GiB and 12 logical processors. For a small-footprint first experiment, start just Kafka and the host-side Java producer.

```powershell
.\scripts\setup.ps1
& .\.tools\apache-maven-3.9.11\bin\mvn.cmd -B package
.\scripts\start.ps1
.\scripts\ingest.ps1 weather chennai
.\scripts\verify.ps1
```

To build the application, initialize local credentials, ingest samples and exercise the complete flow:

```powershell
.\scripts\demo.ps1
.\scripts\smoke-test.ps1 -Browser
```

Open the [Control Center](http://127.0.0.1:18000/), [OpenAPI reference](http://127.0.0.1:18000/docs) or [Flink UI](http://127.0.0.1:18081/). Use the map origin filter to switch between agency stations and model sampling points. The event inspector exposes the original units, revision, Kafka coordinates and source-response reference.

```powershell
.\scripts\ingest.ps1 flood tiruchirappalli
.\scripts\ingest.ps1 usgs USGS-02292740
.\scripts\ingest.ps1 nwdp-rain -PageSize 8
.\scripts\ingest.ps1 nwdp-level -PageSize 8
.\scripts\ingest.ps1 nws-observation KNYC
.\scripts\ingest.ps1 nws-forecast central-park-sample
.\scripts\ingest.ps1 nws-alerts NY
.\scripts\download-data.ps1 -From 2015-12-01 -To 2015-12-02 -Location chennai
.\scripts\run-batch.ps1
.\scripts\stop.ps1
.\scripts\resume.ps1
```

Daily archive backfills resume from successful request manifests. NWDP accepts a bounded page size and row offset. Polling mode is available through scripts/poll.ps1. Source rate guards, the local raw spool and the savepoint pointer live under .runtime. Keep that directory and .env when restarting.

| Compose profile | Purpose | Dependencies |
|---|---|---|
| core | Kafka and persistent broker data | Host Java producer uses loopback port 19092 by default. |
| streaming | Flink coordinator and worker | Core topics and the compiled job JAR |
| lakehouse | MinIO, bucket initializer, archiver and PostgreSQL | Kafka, generated local credentials and raw-response spool |
| batch | Internal Spark job runner | PostgreSQL JDBC catalogue, MinIO and the checked Spark connectors |
| orchestration | Hourly Airflow scheduler | Batch service and persistent scheduler metadata |
| cdc | PostgreSQL logical replication and Debezium | Use [the private acceptance test and startup procedure](docs/runbooks/cdc.md). |
| registry | Apicurio Registry and schema checks | PostgreSQL and the packaged Flink JAR. Run `.\scripts\verify-registry.ps1` or add `-Samples` with populated measurement and alert data. [Contract verification](docs/runbooks/registry.md) |
| observability | Prometheus, Grafana and read-only collectors | Run `.\scripts\start-monitoring.ps1` after the core demo. See the [monitoring runbook](docs/runbooks/monitoring.md). |
| analytics | Trino 476 and dbt Core 1.9.8 | A published Spark batch, the shared Iceberg JDBC catalog and MinIO. See the [analytics runbook](docs/runbooks/analytics.md). |
| replay | Replay worker, authenticated operator controls and isolated Flink job | PostgreSQL, an available Flink slot and the historical series selected for the session |
| quality | Great Expectations and stored reports | Published batch and [quality runner](docs/runbooks/quality.md) |
| lineage | Marquez, instrumented Spark and Airflow, dbt adapter | [Lineage procedure](docs/runbooks/lineage.md) and populated warehouse |
| satellite | IMERG grid subset and dedicated Iceberg processing | [Fixture or authorized file](docs/runbooks/imerg.md) |
| frontend | FastAPI and built React application on one origin | PostgreSQL, read-only role and frontend/dist |

The start scripts use the dedicated hydraflow project by default. Set HYDRA_PROJECT to a hydraflow-prefixed project name to rehearse a fresh installation in a second checkout with its own .env. Restart and stop are project-scoped. Host ports can be set with HYDRA_KAFKA_PORT, HYDRA_FLINK_PORT and HYDRA_API_PORT. See the [operations runbook](docs/runbooks/local.md) and [compatibility matrix](COMPATIBILITY_MATRIX.md).

## Verification

- Run `.\scripts\inspect-iceberg.ps1` for a dry-run inventory or add `-CompactSilver` for a snapshot-preserving rewrite with a full multiset comparison. [Measured storage results](BENCHMARK_RESULTS.md#archive-and-spark-on-13-december-2026).
- Run `.\scripts\verify-analytics.ps1` after a completed Spark batch to compare both snapshot IDs, build and test the dbt models, check real-source freshness and run the analytical queries.
- Java unit tests cover source parsing, corrected revisions, negative gauge heights, retry decisions and malformed input. Run the Maven test goal from the root.
- scripts/smoke-test.ps1 checks one served USGS revision against its SHA-256 source response, upstream feature, original Kafka record, archived bytes and Silver/Gold snapshot files.
- The browser check reads a real event ID from the API, inspects the same record in the UI, opens an observed station marker and verifies the batch table. Its screenshot uses the running application.
- The [isolated recovery lab](docs/runbooks/load.md) tested 6,000 and 10,000 synthetic messages with a worker restart. Both runs caught intermediate duplicates and matched all valid IDs in PostgreSQL after Spark. Run `.\reliability-lab\run-load.ps1 -EnableTest` for the smaller baseline.
- `reliability-lab/restart-worker.ps1 -EnableTest` restarts the local HydraFlow worker. It checks each enabled Flink job for a new restore and a later completed checkpoint. The latest report is in `.runtime/recovery.json` and dated results are in `.runtime/experiments`.

## Measured performance

| Synthetic workload | Measured producer/s | p95 latency | Recovery + drain | Final rows | Missing / extra |
|---|---:|---:|---:|---:|---:|
| 1,000 baseline | 99.852 | 309 ms | No interruption | 918 | 0 / 0 |
| 6,000 continuous | 100.013 | 7,772 ms | 9.756 + 2.068 s | 5,490 | 0 / 0 |
| 10,000 skewed burst | 252.941 | 11,097 ms | 13.425 + 1.031 s | 9,095 | 0 / 0 |

The largest run contained 479 duplicate inputs and 426 rejected IDs. Flink repeated 1,329 primary outputs during recovery. Identity reconciliation found no repeated finalized records. See [benchmark conditions](BENCHMARK_RESULTS.md) and the [larger deployment proposal](docs/runbooks/load.md#larger-installation-configuration-for-evaluation).

![Control Center showing three recorded workloads, registry checks and archive scans](docs/images/engineering.png)

Use `.\scripts\export-reports.ps1` after a successful experiment and `.\scripts\verify-registry.ps1 -Samples` once both measurement and alert data are available. Refresh Engineering to read the saved summaries. The other views read current quality, lineage, CDC and satellite endpoints. A clean installation starts without the primary installation's reports.

To reproduce a full installation independently, use `.\scripts\rehearse.ps1` on a committed revision after reading the [isolation and resource instructions](docs/runbooks/rehearsal.md).

## Data contracts and learning

Start with the [project walkthrough](PROJECT_WALKTHROUGH.md), [source catalogue](DATA_SOURCE_CATALOG.md), [measurement dictionary](docs/data-dictionary/measurement.md), [canonical JSON Schema](schemas/json/environment-v1.json) and [learning roadmap](LEARNING_ROADMAP.md). The [flow ownership document](docs/architecture/flows.md) describes archival, streaming and scheduled batch responsibilities.

Open-Meteo and its model providers supply forecast and historical products. The modelled flood product uses Copernicus Emergency Management Service GloFAS. USGS supplies provisional gauge and discharge observations. The Central Water Commission supplies the NWDP products. Map land geometry comes from [Natural Earth](https://www.naturalearthdata.com/about/terms-of-use/). Data reuse and attribution follow each provider's terms. The repository licence applies to HydraFlow code.

## Security and remaining scope

Secrets are generated locally in ignored .env. PostgreSQL separates writer and API reader roles. MinIO has a bucket-scoped application principal. Kafka and Flink use local plaintext connections. Keep these services behind loopback and the private Compose network. Deployment to a shared environment requires TLS, broker ACLs, external secret storage, replicated infrastructure and tested backups.

Read the [local security review](docs/runbooks/security.md) before enabling optional services. See [known issues](KNOWN_ISSUES.md) and the [full development specification](docs/MASTER_SPEC.md). The [Replay Studio](docs/runbooks/replay.md) has verified pause/resume and live-topic isolation. The [Trino and dbt verification record](docs/runbooks/analytics.md) covers the local lakehouse. The [monitoring dashboards](docs/runbooks/monitoring.md) cover the live pipeline and replay checkpoints. [Dataset lineage](docs/runbooks/lineage.md) uses an optional private Marquez service. [Satellite ingestion](docs/runbooks/imerg.md) has only been tested with offline synthetic input. No performance or disaster-response certification is claimed.

## Optional verification profiles

[Batch quality](docs/runbooks/quality.md) uses Great Expectations against a committed PostgreSQL publication. [Dataset lineage](docs/runbooks/lineage.md) uses a private Marquez database and native Spark and Airflow integrations. The latest verified data on 13 December comprised 331 real and 20 synthetic revisions.

Exercise Kafka failover independently with [the three-broker lab](BENCHMARK_RESULTS.md#three-broker-acceptance-on-13-december-2026). Kafka replication in the lab leaves the standard local broker unchanged. Remaining priorities include an authorized satellite file, tested backup restoration, longer load trials and additional observed lineage edges.
