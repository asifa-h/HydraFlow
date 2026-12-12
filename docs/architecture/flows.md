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
| Debezium / replay | Station configuration / immutable historical archive | Isolated CDC / replay topics | Independent consumers. Keep live measurements and official alerts isolated. |

Spark and Trino share the PostgreSQL-backed Iceberg JDBC catalog (schema V1) and the MinIO warehouse. Spark accesses files through Hadoop S3A. Trino uses its native S3 client. The analytics verification reads both published snapshots by ID and reconciles the Gold sample count against the real logical measurements in Silver. Model forecasts have a valid time and a nullable issue time. A gauge observation can have a negative value relative to its datum. Stream freshness rules apply separately to historical backfills.
