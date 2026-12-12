# Trino and dbt analytics

Run a successful Spark materialization before starting the analytics check. On an installation created with the V0 JDBC catalog, back up the PostgreSQL catalog schema, then run the current Spark job once. Iceberg applies its additive V1 catalog upgrade. Both engines use the existing warehouse and catalog name. The dbt profile creates its models in `hydro.marts`. Trino has no published host port.

```powershell
.\scripts\run-batch.ps1
.\scripts\verify-analytics.ps1
```

The verification selects the newest PostgreSQL batch receipt, queries Silver and Gold at the recorded snapshot IDs, and compares the serving count, Silver revisions and Gold real logical samples. dbt tests the marts and runs its incremental branch again. The check executes each SQL file in `analytics/sql` and reports its result count. Read the returned columns directly through the private Trino CLI when exploring one query.

```powershell
$sql = Get-Content -Raw analytics/sql/gauge-trends.sql
docker compose --profile '*' exec -T trino trino --output-format TSV_HEADER --execute $sql
```

Flink validates input. Spark owns Bronze, Silver, Gold and the transactional PostgreSQL publication. dbt owns a latest-revision view and quality models. Its source freshness warning measures time since receipt of any real Silver revision. Use `source-freshness.sql` for each source and origin. The station threshold query uses the read-only PostgreSQL connector to look up referenced thresholds and retains unknown status when required information is missing.

```mermaid
flowchart LR
    S[Silver measurements] --> L[Latest measurement view]
    S --> Q[Incremental revision quality]
    Q --> D[Source and UTC day]
    D --> M[Source quality mart]
```

`dbt docs generate` writes the model catalog, manifest with dependencies, and HTML viewer in the ignored `analytics/dbt/target` directory. The source tables and checked-in model documentation let a fresh checkout reproduce the graph.

## Verification on 9 December 2026

| Check | Observed result |
|---|---|
| Spark materialization | Batch `bfde0887-a69a-4b4a-88a4-d14e81b59c38` completed after the V1 change. |
| Trino snapshot reconciliation | Silver `1865357926810975592` contained 345 revisions, matching PostgreSQL. Gold `7717780507408895677` contained 325 real samples, matching the distinct real logical IDs in Silver. Silver included 20 labeled synthetic revisions. |
| dbt models and tests | The initial staging table contained 345 rows. After adding the latest-revision view, `dbt build` passed 13 of 13 nodes (four models and nine tests). The selected incremental branch passed 10 of 10 nodes with `MERGE (0 rows)` for unchanged input. |
| Source freshness | At 08:20:32 UTC the newest real ingestion was 6 December at 08:51:12 UTC. dbt returned WARN under the 24-hour threshold. The docs catalog was generated. |
| SQL examples | Quality 9 rows, gauge trends 9, historical comparison 144, hourly environment 325, regional rainfall 3, freshness 9, station measurements 22, station threshold assessments 3 and time window 63. The referenced threshold table contained zero rows. |
| P0 regression | The frontend production build passed. The USGS record `f35e0854df46e5de8b3920e3fdf6060c32ff092b1053a910bb1ccade1bf46782` matched feature `000741de-8ebb-414e-b5b7-7669bd5027fa` and `hydro.water-level.raw` partition 2, offset 0. The Edge test passed in 5.5 seconds including runner startup. |
| Flink after Docker startup | Jobs were absent from the standalone JobManager. JobManager submission logs identified the live and replay job directories. Live restored checkpoint 883 and completed 887. Replay restored checkpoint 661 and completed 665. |
| Live-source retry | After an initial disk-full failure, the Java producer acknowledged two real revisions for USGS-02292740. Trace `89e58bdb-0ef4-4b8c-a79c-21e73eb041b9`, source SHA-256 `2793defbf597851b8c2c7ecad2773e8c9ceaa7fff39fb9855cfebbd9f1b52d0e`. |
| New Spark receipt | Batch `2db00e45-fb1c-4bcd-9905-2ab7413a3a9a`, Silver `7397257114303188501`, Gold `6327611301962161489`. Trino found 347 revisions, including 20 synthetic revisions, and 327 real logical samples. |
| Incremental acceptance | dbt recorded `MERGE (2 rows)` at 08:29:36 UTC and passed all 13 nodes. A second merge wrote zero rows. Disk exhaustion interrupted the final reconciliation test of that second run and artifact output. The isolated retry at 08:36 UTC passed all 13 build nodes and all 10 rerun nodes. Source freshness passed with an age of 558.199116 seconds. The catalog was regenerated and all nine SQL files ran. Station measurements returned 24 rows, and all three threshold assessments returned UNKNOWN. |
| Fresh browser and API data | The provenance smoke matched event `b8121a5659c880c3c41997737830009cd02074fd4a2383a3053f78428f230314` to USGS feature `de4c1c7e-0c61-4698-bd30-c8716bbdfa49`, live raw water-level partition 2, offset 15. Edge passed in 3.3 seconds including runner startup. The live API returned three UNKNOWN assessments. |

On this host the optional analytics engine and the full live stack together exhausted C: twice. Use separate runtime windows when capacity is limited. Run an orderly `scripts/stop.ps1` before the analytics window. `scripts/verify-analytics.ps1` starts the catalog and warehouse dependencies from preserved volumes. Stop Trino after verification and use `scripts/resume.ps1` for the live pipeline.

## Verification on 12 December 2026

The live services were stopped with `scripts/stop.ps1` before running `scripts/verify-analytics.ps1`. The check used the published results of batch `5f5593c9-bc23-55b3-bc6a-7758a5303470`.

| Check | Observed result |
|---|---|
| Snapshot reconciliation | Silver snapshot `233171860420328803` contained 349 revisions, matching PostgreSQL. Gold snapshot `7116229695615678393` contained 329 samples, matching the distinct real logical IDs in Silver. The 20 synthetic revisions were excluded. |
| dbt incremental model | `stg_revision_quality` merged two rows at 17:10:49 UTC. All 13 build nodes passed. The repeat merged zero rows and all 10 selected nodes passed. |
| dbt source and docs | Source freshness passed with a latest ingestion age of 1230.822714 seconds. This check covers the table as a whole. Individual providers can be older. The catalog was generated at 17:11:30 UTC. |
| Trino examples | All nine SQL files executed. Station measurements returned 26 rows, station thresholds 3 rows, source freshness 9 rows and the time window 63 rows. |
| Return to live operation | After Trino stopped, `scripts/resume.ps1` restored live from `savepoint-a0088f-29a245556f1b` and replay from `savepoint-35fb75-a1e2d60600db`. Flink reported both jobs running with completed checkpoints 2539 and 2307 respectively. Monitoring reported six healthy targets and 30 populated dashboard queries. |
