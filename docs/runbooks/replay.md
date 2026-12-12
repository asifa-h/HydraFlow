# Replay an actual historical series

Start the core demo, then run .\scripts\start-replay.ps1. Replay has an independent Kafka input, validated output, quarantine output and Flink job. The same validation contract is used for live and replayed measurements.

Open Replay studio in the Control Center. Select an existing source, location and variable. Set the original UTC range and a speed of 1×, 10×, 60× or 120×. For operator actions, use the HYDRA_OPERATOR_TOKEN generated in local .env. The UI keeps it in component memory. The API accepts the bearer credential and uses a database role limited to reading accepted observations and managing replay state.

Creating a session freezes up to 100,000 selected revisions into replay.item. Equal timestamps are ordered by event ID. The live value, event time, source, upstream run trace and original Kafka coordinates survive replay. A generated generation number distinguishes a reset from a transport retry. Start, pause, resume and stop are audited in replay.audit.

For a short verification select Chennai reanalysis precipitation from 2015-12-01 00:00 through 01:00 UTC at 120×. Two values one hour apart are dispatched approximately 30 seconds apart. A single-row session completes immediately. A paused session freezes its virtual clock. A reset preserves its frozen inputs and returns it to the start.

```powershell
Get-Content -Raw tests/end-to-end/replay.py | docker compose --profile '*' exec -T api python -
```

The integration test requires that historical demo interval. It checks unauthorized access, control transitions, the two original valid times, replay-only Flink output and unchanged live validated-topic offsets. It creates a real test session and retains its audit history. Concurrent live ingestion can legitimately change the live offsets and invalidate the isolation comparison.
