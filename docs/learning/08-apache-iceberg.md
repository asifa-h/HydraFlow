# Apache Iceberg

An Iceberg table is a versioned set of data files. Its catalogue points readers to committed table metadata.

Snapshots reference manifest lists and data files. The commit boundary separates a reader from files an interrupted writer never committed.

## Follow the implementation

Read batch/materialize.py and infrastructure/postgres/001-serving.sql. lake selects a JDBC catalogue on PostgreSQL and a MinIO warehouse. snapshot reads Iceberg's metadata table. Silver partitions by event month and uses Parquet.

## Run an experiment

```powershell
docker compose --profile '*' exec postgres psql -U hydra_admin -d hydraflow -c 'SELECT table_namespace,table_name FROM catalog.iceberg_tables'
```

Compare snapshot IDs in /api/v1/batches before and after adding a new revision.

## Debugging and recovery

A JDBC connection error can leave uncommitted objects. Avoid object deletion until snapshot retention and active reader lifetimes are established.

## Interview, exercise and assessment

Why must a reader use table metadata? Listing Parquet files can include old or uncommitted files. Use a read-only Spark SQL query with VERSION AS OF and compare two committed Silver snapshots. To check your answer, identify the input, durable output and failure boundary using a concrete project record. Use the chapter number in LEARNING_ROADMAP.md to place this exercise in the sequence.

[Official reference](https://iceberg.apache.org/docs/latest/spark-queries/)

## Inspect the active file set

Run .\scripts\inspect-iceberg.ps1 with batch and its storage dependencies available. Inspect the files and snapshots metadata. The measured Silver rewrite reduced ten active files to six. Older snapshots still referred to prior files. Review the retention preview and check which batch receipts refer to older snapshots.

**Independent exercise**

Write two Spark SQL queries using EXCEPT ALL in opposite directions between retained Silver snapshots. Check a second case with duplicate rows. Explain why equality of row counts alone would miss a substituted event. Do not expire snapshots during this exercise.
