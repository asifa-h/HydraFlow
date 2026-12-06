# dbt analytics engineering

dbt turns SQL model definitions and their dependencies into a repeatable build. This is a planned analytics layer.

Sources describe existing facts, staging models normalize names, and marts encode analytical definitions. Keep ownership of Silver revision identity in Spark.

## Follow the implementation

Read docs/architecture/flows.md and batch/materialize.py. The existing Gold SQL is the comparison baseline. A future dbt model must identify its grain and unique key and test source relationships.

## Run an experiment

```powershell
Get-Content batch/materialize.py | Select-String 'hydro.gold.daily' -Context 0,10
```

Sketch a freshness test for observations that ignores forecast-valid time.

## Debugging and recovery

A failed uniqueness test should prevent dependent marts from being published. The current Spark publication is independent of dbt.

## Interview, exercise and assessment

Which timestamp should measure retrieval freshness? The ingestion timestamp, supplemented by event-time freshness for observations. Write a staging SELECT and an accepted-values test for the four origins. To check your answer, identify the input, durable output and failure boundary using a concrete project record. Use the chapter number in LEARNING_ROADMAP.md to place this exercise in the sequence.

[Official reference](https://docs.getdbt.com/docs/build/models)
