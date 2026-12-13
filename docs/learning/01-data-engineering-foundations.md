# Data engineering foundations

An environmental dataset is a sequence of claims about the world. A data pipeline preserves who made each claim and when it was valid.

A provider can correct a reading after publication. Distinguish event time, retrieval time, storage commit time and revision identity.

## Follow the implementation

Read schemas/json/environment-v1.json and docs/data-dictionary/measurement.md. Events.make attaches a logical series identity and a content or provider revision. The run manifest links it to raw bytes.

## Run an experiment

```powershell
Get-ChildItem .runtime/manifests
```

Trace one reported value to its source unit and UTC time.

## Debugging and recovery

A repeated delivery belongs to the same revision; a correction can add a different revision.

## Interview, exercise and assessment

Can two stations report the same value at the same instant? Yes; their station and series identity distinguishes them. Compare the hash for a retried record with one whose measurement changed. To check your answer, identify the input, durable output and failure boundary using a concrete project record. Use the chapter number in LEARNING_ROADMAP.md to place this exercise in the sequence.

[Official reference](https://www.usgs.gov/mission-areas/water-resources)

## Choose the unit of work

Read the response, observation and revision identities in PROJECT_WALKTHROUGH.md. One bounded USGS request supplied two readings. Repeating a download can produce a new request ID without a new revision. With the demo running, open /api/v1/sources and compare the totals with /api/v1/overview. Group origins separately. The alerts endpoint has its own document contract.

**Independent exercise**

Write a script using the observations endpoint with limit=20. Follow next_offset to exhaustion, check event_id uniqueness and reconcile counts by origin. Handle a missing page by failing explicitly. Why might two consecutive pages disagree during publication? Repeat against a fixed database snapshot.
