# Change data capture

Follow [the CDC runbook](../runbooks/cdc.md) to start a dedicated fixture. Compare infrastructure/cdc/init.sql, changes.py and test_flow.py. Locate the publisher, the pgoutput slot, the three topic transforms and the transaction that advances current_state before committing Kafka delivery.

The WAL position identifies source progress. A Kafka offset identifies a physical record within one partition. A row key identifies the operational entity. Explain why the three are distinct. Watch the connector stop and estimate how long the remaining WAL retention could accommodate a measured change rate.

Read cdc.history for the station rename and trace both labels. Modify the test to change active twice, then deliver the earlier Kafka coordinate again. Check that the newer label and active flag survive. Add an assertion proving that no observation was changed. How would you reconstruct past configuration if effective time differed from commit time?

If the worker is healthy but records stop, inspect task status, slot activity, retained bytes, projection heartbeat and the three topic positions separately. Review the snapshot and recovery procedure before taking any action that alters offsets.

## Measure apply delay

Run .\scripts\check-cdc.ps1 -EnableTest in its own project. Compare PostgreSQL WAL retention with Connect task state and cdc.heartbeat. The projection stores the source timestamp and the time of the SQL write. Kafka tombstones carry no source timestamp. Use the [CDC results](../runbooks/cdc.md) to identify the slower initial snapshot.

**Independent exercise**

Write a query grouping apply latency by operation and excluding missing timestamps. Add a test asserting that a tombstone never contributes a zero-duration observation. Why can slot retention increase even when the connector process is alive?
