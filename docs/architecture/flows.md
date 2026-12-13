# Ownership and recovery boundaries

| Owner | Input | Durable destination | Trigger and recovery |
|---|---|---|---|
| Java source adapter | Approved public endpoint, configured date and location | Immutable source bytes, request manifest and keyed raw Kafka topics | Scheduled fetch or bounded run. Resume from completed run only. |
| Flink validation job | Measurement topics, one consumer group | Validated, late, aggregate or dead-letter topic | Event time; checkpoint offsets with keyed state. An uncommitted sink record can recur. |
| Archiver | Raw and processed Kafka records | MinIO objects identified by topic, partition and offset | Independent group; persist before committing offset. |
| Spark | Raw batches and archived validated events | Iceberg Silver facts and Gold aggregates, Parquet on MinIO | Airflow owns batch scheduling. Merge by source identity and revision, track snapshots. |
| Serving loader | Committed Silver/Gold | Indexed PostgreSQL facts and run metadata | Reapply by primary key in transactions. |
| FastAPI / React | Read-only serving views | Research control center | Request time. Explicit unavailable and empty states. |
| Trino / dbt | Iceberg snapshots | Analyst queries and derived marts | P1. Spark owns base facts, dbt owns downstream SQL models. |
| Replay service and isolated Flink job | Selected revisions frozen in PostgreSQL by session | Dedicated replay input, validated and quarantine topics | Session controls are audited. The job restores its own state and leaves live offsets unchanged. |
| Monitoring | Read-only pipeline metrics and local resource samples | Prometheus volume and two provisioned Grafana dashboards | Start monitoring after resuming live services. |
| Schema verification | Versioned JSON contracts and optional API samples | Private Apicurio registry backed by a separate PostgreSQL database | Check compatibility and verify packaged schemas before release. |
| Debezium / Kafka Connect | Station, source and threshold configuration | Three hydro.cdc topics and PostgreSQL cdc history and current state | Isolated acceptance run verified initial snapshot, change propagation and recovery. |

Spark and Trino share the PostgreSQL-backed Iceberg JDBC catalog (schema V1) and the MinIO warehouse. Spark accesses files through Hadoop S3A. Trino uses its native S3 client. The analytics verification reads both published snapshots by ID and reconciles the Gold sample count against the real logical measurements in Silver. Model forecasts have a valid time and a nullable issue time. A gauge observation can have a negative value relative to its datum. Stream freshness rules apply separately to historical backfills.

## Additional evidence paths

- Airflow optionally sends a publication receipt to the private quality runner. Its PostgreSQL result is independent of the batch transaction.
- Instrumented Airflow, Spark, the publisher and the dbt artifact adapter emit observed job and dataset events to Marquez. GET /api/v1/lineage reads those events.
- The IMERG adapter has a separate granule, masked cell and summary path. The network-isolated fixture uses a local catalogue. No real satellite product has been verified.
- Engineering reads CDC slot and projection history, optional service health, quality reports, real satellite summaries, the SQL archive ledger and two fixed summary files. No Docker socket or fault injection command is exposed.
