# Data lineage and provenance

Record provenance explains one result. Dataset lineage describes dependencies between jobs and tables.

One observation links to a run manifest, immutable source bytes, Kafka offset and a Silver snapshot. An Airflow run describes a larger publication.

## Follow the implementation

Read tests/end-to-end/provenance.py and lakehouse/archive.py. The smoke test verifies a raw SHA-256, source feature, canonical value, archived Kafka bytes and catalogue snapshot references. OpenLineage/Marquez remain target integrations.

## Run an experiment

```powershell
.\scripts\smoke-test.ps1
```

Follow a gauge event backward from the API to the provider feature ID.

## Debugging and recovery

If a retention window removes a Kafka record, historical object provenance can remain available, but the live broker readback test changes meaning.

## Interview, exercise and assessment

Can an OpenLineage job edge identify the exact upstream row? Row-level identity requires additional provenance. Draw a lineage graph for one Gold daily total and list the exact revisions used. To check your answer, identify the input, durable output and failure boundary using a concrete project record. Use the chapter number in LEARNING_ROADMAP.md to place this exercise in the sequence.

[Official reference](https://openlineage.io/docs/spec/)

## Reproduce and inspect

Use [the lineage runbook](../runbooks/lineage.md). Trace the native Airflow task through orchestration/dags/publish_event.py, batch/job_server.py and backend/lineage.py. Join the publication UUID to the serving receipt. Write a test for mismatched dbt invocation IDs in infrastructure/lineage/dbt_events.py. Why does a completed task alone tell you little about a single sensor revision? Verify that revision separately with tests/end-to-end/provenance.py.
