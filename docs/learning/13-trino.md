# Trino

Trino reads the Parquet-backed Iceberg warehouse through the same PostgreSQL JDBC catalog as Spark. The internal `hydro` connector uses catalog schema V1 and MinIO's S3 endpoint. The separate `servingdb` connector reads station threshold metadata with the PostgreSQL reader role. The API continues to serve the published PostgreSQL facts.

## Run an experiment

Run `.\scripts\verify-analytics.ps1` after a successful batch. Find the Silver and Gold snapshot IDs in its output and compare them with the newest `serving.batch_run` receipt. The verifier uses `FOR VERSION AS OF` to pin both reads to the snapshots Spark published.

```powershell
$sql = Get-Content -Raw analytics/sql/historical-comparison.sql
docker compose --profile '*' exec -T trino trino --output-format TSV_HEADER --execute $sql
```

Inspect a station time series and identify gaps between successive samples. Open the regional rainfall query to see how many stations actually contributed to each district-day statistic. [Analytics runbook](../runbooks/analytics.md)

## Debugging and assessment

Check the JDBC catalog name, schema version, warehouse URI and object-store credentials when a query fails. Why could counts agree across two catalogs? Equal counts can occur with different records. Pin snapshots by ID, count distinct real logical measurements, and trace a known revision to its source bytes. [Iceberg connector reference](https://trino.io/docs/current/connector/iceberg.html)

## Compare the same snapshot

Trino 476 reads the JDBC catalog and MinIO independently of Spark. scripts/verify-analytics.ps1 pins comparisons to the receipt's snapshot IDs. Inspect analytics/sql and the catalog settings in infrastructure/trino. If view lookup fails, check the V1 catalog and the warehouse path before blaming the query. Stopping Trino leaves the serving API available.

**Independent exercise**

Write a read-only query that groups Silver revisions by origin for a specific snapshot. Reconcile it with PostgreSQL at a stable publication and compare EXPLAIN with and without a selective date predicate. Why can two correct queries disagree if they read different snapshots?
