# Learning roadmap

Read [the walkthrough](PROJECT_WALKTHROUGH.md) alongside the following chapters. Begin with a local real-source run and revisit its manifest, broker coordinates and committed event as you progress.

| Order | Chapters | Practical checkpoint |
|---|---|---|
| 1–4 | [Foundations](docs/learning/01-data-engineering-foundations.md), [Docker](docs/learning/02-docker-infrastructure.md), [Kafka](docs/learning/03-apache-kafka.md), [Java ingestion](docs/learning/04-java-ingestion.md) | Identify the original provider bytes and exact acknowledged partition. |
| 5–8 | [Flink](docs/learning/05-apache-flink.md), [event time](docs/learning/06-stream-processing.md), [lakehouse](docs/learning/07-data-lakehouse.md), [Iceberg](docs/learning/08-apache-iceberg.md) | Explain a quarantine decision and locate an Iceberg snapshot. |
| 9–11 | [Spark](docs/learning/09-apache-spark.md), [Airflow](docs/learning/10-apache-airflow.md), [modelling](docs/learning/11-data-modelling.md) | Follow a successful DAG to the PostgreSQL primary key. |
| 12–14 | [dbt](docs/learning/12-dbt.md), [Trino](docs/learning/13-trino.md), [CDC](docs/learning/14-change-data-capture.md) | Reconcile Spark snapshots in Trino, inspect the dbt incremental run and inspect a Debezium snapshot and replay a station update. |
| 15–18 | [Quality](docs/learning/15-data-quality.md), [observability](docs/learning/16-observability.md), [lineage](docs/learning/17-data-lineage.md), [production engineering](docs/learning/18-production-engineering.md) | Run the worker-restart experiment and trace a stored observation back to its provider. |
