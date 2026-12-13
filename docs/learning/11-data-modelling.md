# Data modelling and PostgreSQL

Start with the grain: one serving.observation row represents one accepted revision. A batch_run represents a successful materialization.

event_id is unique; logical_id links revisions. Source, origin, site, event type, unit and time prevent an aggregation from mixing incompatible readings.

## Follow the implementation

Read infrastructure/postgres/001-serving.sql, 002-stage.sql and backend/api.py. publish uses distinct event IDs and an upsert inside the publication transaction. The API uses parameterized filters and a read-only connection pool.

## Run an experiment

```powershell
docker compose --profile '*' exec postgres psql -U hydra_admin -d hydraflow -c 'SELECT source,origin,count(*) FROM serving.observation GROUP BY 1,2'
```

Explain why one sampling location can have multiple source products.

## Debugging and recovery

A failed publish rolls back the serving transaction. A later retry can reuse staged rows with the same run key.

## Interview, exercise and assessment

Can a mean of water level and discharge be interpreted? Their units and physical quantities are different. Create a local query grouping readings by unit as well as measurement type. To check your answer, identify the input, durable output and failure boundary using a concrete project record. Use the chapter number in LEARNING_ROADMAP.md to place this exercise in the sequence.

[Official reference](https://www.postgresql.org/docs/16/ddl-constraints.html)

## Choose the correct grain

Query serving.observation by origin and group the records by source, site, kind and unit. Compare the Java revision ID with the ranking in batch/materialize.py. Preserve original units, station datum and provider series when comparing revisions. Read the daily model output separately from the gauge records.

**Independent exercise**

Build a SQL fixture with two corrections, a second series at the same station and one synthetic record. Write a deterministic latest-revision view and assert its grain. Which key prevents a forecast issued for the same valid time from overwriting a gauge observation?
