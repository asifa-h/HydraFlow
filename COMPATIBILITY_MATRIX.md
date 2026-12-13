# Compatibility matrix

| Boundary | Pinned runtime | Verification |
|---|---|---|
| Host | Windows 11, JDK 17.0.12, Maven 3.9.11, Docker 29.10.1, Compose 5.8.1, Node 25.9.0 | Checked locally. Maven lives in .tools and uses the host JDK. |
| Broker / producer | apache/kafka:4.4.0 and kafka-clients 4.4.0 | KRaft round trip, keyed readback and producer acknowledgements. [Kafka Docker](https://kafka.apache.org/44/getting-started/docker/) |
| Stream / broker | Flink 1.20.5 Java 17, flink-connector-kafka 3.4.0-1.20 | Connector 3.4.0 is listed for Flink 1.20.x. The initial 1.20.6 image tag was unavailable. Verified the deployed 1.20.5 image against the dedicated Kafka broker. [Flink connector downloads](https://flink.apache.org/downloads/) |
| Java JSON | Jackson BOM 2.19.4 | Aligns Jackson core, annotations and databind. The initial mixed set caused BufferRecycler.releaseToPool failures. Rebuilt job and tests passed. |
| Batch / table format | Apache Spark 3.5.7, Scala 2.12, Java 17 in the container, iceberg-spark-runtime-3.5_2.12 1.8.1 | Verified MERGE, latest-revision aggregates, committed Parquet and snapshot queries. [Iceberg Spark](https://iceberg.apache.org/docs/1.8.1/spark-getting-started/) |
| Spark / object storage | Hadoop AWS 3.3.4, AWS SDK bundle 1.12.262, MinIO RELEASE.2025-09-07T16-13-09Z | Spark uses HadoopFileIO and path-style S3A with the MinIO endpoint. MinIO and mc are pinned by registry digest in compose.storage.yml. [Hadoop S3A](https://hadoop.apache.org/docs/r3.3.4/hadoop-aws/tools/hadoop-aws/index.html) |
| Catalogue / serving | PostgreSQL 16 alpine image pinned by digest, JDBC driver 42.7.7 | Verified independent catalogue/serving schemas, scoped reader role, transactional materialization and restart. [Iceberg JDBC](https://iceberg.apache.org/docs/latest/jdbc/) |
| Orchestration | apache/airflow:slim-2.10.5-python3.11 | Hourly DAG completed against the internal Spark runner using the lightweight SequentialExecutor. [Airflow DAGs](https://airflow.apache.org/docs/apache-airflow/2.10.5/core-concepts/dags.html) |
| Archive / API | Python 3.12.11 container, confluent-kafka 2.11.0, psycopg 3.2.9, FastAPI 0.168.0, Starlette 1.10.0, pip 26.3.1 | Broker-to-MinIO readback, connection pooling and live API checks. See backend/requirements.txt. |
| Schema Registry | Apicurio Registry 3.4.0, PostgreSQL, jsonschema 4.25.0 | SQL storage, compatibility rule dry runs, Flink JAR parity and real sample validation verified. |
| Monitoring | Prometheus 3.13.7, Grafana 13.4.0, prometheus-client 0.22.1 | Images pinned by digest. Tested six scrapes and all 30 dashboard expressions through the authenticated datasource proxy. |
| Analytics | Trino 476, Iceberg JDBC catalog schema V1, dbt Core 1.9.8, dbt-trino 1.9.3 | Spark 3.5.7 / Iceberg 1.8.1 and Trino read the same Silver and Gold snapshots. The original V0 setting failed Trino view lookup. The upgrade was tested on the existing catalog. |
| CDC | Debezium 3.5.2.Final with Connect 4.2.0, PostgreSQL 16 and Kafka 4.4.0 | [Snapshot, restart, update, deletion and idempotency](docs/runbooks/cdc.md) verified in a fresh profile. |
| Browser | React 19.1.1, Vite 6.4.6, TypeScript 5.8.3, Tailwind 4.3.5, MapLibre GL 5.24.1, Playwright 1.55.1 | Type-checked production build and Edge smoke. Locked package graph in frontend/package-lock.json. |

Future connector pins require an isolated integration check. Switching the Java toolchain on Windows is unnecessary for this tested combination.

The [lineage profile](docs/runbooks/lineage.md) verifies Marquez 0.50.0, Airflow provider 2.0.0 on Airflow 2.10.5 and OpenLineage Spark 1.27.0 for Scala 2.12. openlineage-dbt 1.27.0 rejected Trino. The shipped adapter reads dbt 1.9.8 execution artifacts.

Great Expectations 1.7.1, pandas 2.1.4, NumPy 1.26.4 and psycopg 3.2.9 passed the [Airflow check](docs/runbooks/quality.md) on Python 3.12.11.

The optional satellite fixture uses h5py 3.13.0, NumPy 1.26.4, PyArrow 19.0.1 and the pinned Spark/Iceberg runtime. A local synthetic test does not confirm the provider's file properties. The [rehearsal](docs/runbooks/rehearsal.md) also exercised the API with a read-only root, the Spark readiness endpoint, the scheduler health check and both browser tests on an empty project.
