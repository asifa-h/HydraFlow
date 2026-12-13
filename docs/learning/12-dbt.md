# dbt analytics engineering

Spark publishes immutable revisions to Silver. dbt reads those revisions and builds a quality mart with one row per source and origin. Follow the four models under `analytics/dbt/models`.

| Model | Grain and purpose |
|---|---|
| `stg_revision_quality` | One row per event ID. The incremental merge adds previously unseen revisions and retains quality flags. |
| `int_source_day` | One row per source, origin and UTC valid date. Counts revisions, logical measurements and flagged rows. |
| `mart_source_quality` | One row per source and origin. The reconciliation test compares both totals against Silver. |
| `int_latest_measurement` | One row per logical measurement. The view uses Spark Gold's ordering to resolve corrections. |

## Run an experiment

After a successful Spark batch, run `.\scripts\verify-analytics.ps1`. Inspect the row count from the first merge and the repeated build. A newly accepted revision increases the first count. Unchanged input produces a zero-row merge. The generated model graph is in `analytics/dbt/target/manifest.json`. [Analytics runbook](../runbooks/analytics.md)

## Debugging and assessment

A failed uniqueness test can skip dependent models. Inspect the failed test and its compiled SQL before trusting the mart. Compare the real-source freshness result with `analytics/sql/source-freshness.sql`. Which timestamp measures retrieval freshness? Compare the most recent ingestion time with the current time. For observations, examine the latest valid time separately. Forecasts and historical reanalysis have different valid-time semantics.

[Official model documentation](https://docs.getdbt.com/docs/build/models)

## Check a model against its inputs

Use .\scripts\verify-analytics.ps1 after publication. dbt compiles references into Trino queries and builds objects under hydro.marts. Check the second incremental build as well as the first. Match manifest.json and run_results.json to one invocation before reading lineage. An incompatible native dbt wrapper can fail after dbt itself succeeds.

**Independent exercise**

Add a singular test that returns any real-only mart row derived from a synthetic origin. On an isolated fixture, deliberately include a simulated record and verify the test fails. How would an incremental filter miss a correction to yesterday's reading?
