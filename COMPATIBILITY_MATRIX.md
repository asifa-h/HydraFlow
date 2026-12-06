# Compatibility matrix

| Boundary | Selection | Basis and verification |
|---|---|---|
| Windows host | JDK 17.0.12, Docker Engine 29.10.1 Linux, Compose 5.8.1 | Direct host inspection on 2026-12-06. |
| Broker and producer | apache/kafka:4.4.0, Kafka Java client 4.4.0, Java release 17 | Existing immutable-by-version Docker image. Use isolated KRaft process and volume. Verify actual protocol round trip. [Kafka](https://kafka.apache.org/44/) |
| Flink and Kafka connector | Flink 1.20.5, flink-connector-kafka 3.4.0-1.20, Java 17 | Apache lists 3.4.0 for 1.20.x. Package the matching connector with the job. [Connector releases](https://flink.apache.org/downloads/) |
| Spark and Iceberg | Spark 3.5.x / Scala 2.12 requires iceberg-spark-runtime-3.5_2.12; pin patch releases during storage acceptance | [Iceberg Spark guide](https://iceberg.apache.org/docs/latest/spark-getting-started/). Runtime and JDBC catalog checks pending. |

Unselected integrations remain in the target specification. An upstream compatibility listing alone cannot verify a cross-service deployment.
