# Trino

Trino executes distributed SQL across connector-backed catalogues. It is a planned independent reader of the Iceberg tables.

The coordinator plans work; workers scan files. A compatible catalogue, object endpoint and file URI scheme are prerequisites for reading the same snapshots as Spark.

## Follow the implementation

Read COMPATIBILITY_MATRIX.md and batch/materialize.py. The JDBC catalogue location and s3a warehouse in session define the interoperability test. The serving API currently uses PostgreSQL.

## Run an experiment

```powershell
docker compose --profile '*' exec postgres psql -U hydra_admin -d hydraflow -c 'SELECT table_name,metadata_location FROM catalog.iceberg_tables'
```

Compare catalogue metadata URIs with the table identifiers in Spark.

## Debugging and recovery

A successfully opened SQL connection establishes no evidence that the connector can access the warehouse.

## Interview, exercise and assessment

Why can two engines disagree? They can use different catalogues, snapshots or credential scopes. Design a compatibility test that compares counts and snapshot IDs across two engines. To check your answer, identify the input, durable output and failure boundary using a concrete project record. Use the chapter number in LEARNING_ROADMAP.md to place this exercise in the sequence.

[Official reference](https://trino.io/docs/current/connector/iceberg.html)
