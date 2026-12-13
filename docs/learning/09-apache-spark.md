# Apache Spark

Spark constructs a query plan and splits work into tasks. A transformation describes work; actions and SQL writes execute it.

Reading object envelopes, extracting typed columns and partitioning by revision produce different physical stages. Window ranking and groupBy can trigger shuffles.

## Follow the implementation

Read batch/materialize.py, batch/job_server.py and compose.batch.yml. session pins Spark settings and endpoints. lake merges Bronze and Silver, then groups Gold. publish stages rows and commits a PostgreSQL transaction.

## Run an experiment

```powershell
.\scripts\run-batch.ps1
```

Compare row counts after a repeated run and compare Gold snapshot IDs. Independent snapshots can contain equal results.

## Debugging and recovery

Inspect batch logs on HTTP 503. Check the Spark/Scala artifact suffix, S3 endpoint, credentials, memory and catalogue role.

## Interview, exercise and assessment

Which operation forces work? A write or count, while a select can remain a logical plan. Use explain('formatted') to locate exchanges and partition filtering for a one-month query. To check your answer, identify the input, durable output and failure boundary using a concrete project record. Use the chapter number in LEARNING_ROADMAP.md to place this exercise in the sequence.

[Official reference](https://spark.apache.org/docs/3.5.7/sql-performance-tuning.html)

## Measure incremental input

pending_objects lists validated paths and compares them with serving.processed_archive. publish records the new paths and the batch receipt in one SQL transaction. An unchanged invocation can reuse earlier snapshots. Changed input still triggers Gold recomputation. Compare the latest two scan counts in Engineering after two sequential calls to scripts/run-batch.ps1.

**Independent exercise**

Write a test that feeds two known paths and one unseen path to a test implementation of the selection rule. Reject a changed byte count for an existing immutable key. Why does this ledger reduce reads without reducing the number of list operations?
