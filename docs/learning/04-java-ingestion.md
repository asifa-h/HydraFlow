# Java ingestion

An adapter turns a product-specific HTTP response into a set of measurements. It also defines the stable request and polling interval.

HttpSource uses bounded retries, Retry-After and jitter. Ingestion takes a per-request lock. RunStore preserves bytes before parsing and atomically advances the cursor after acknowledgements.

## Follow the implementation

Read ingestion/java-producer/src/main/java/io/hydraflow/ingest and scripts/ingest.ps1. OpenMeteo validates parallel hourly arrays. Usgs preserves series and provisional qualifiers. Nwdp retains source local time and labels the configured timezone.

## Run an experiment

```powershell
.\scripts\ingest.ps1 history chennai -Day 2015-12-01
```

Run the same daily backfill twice. Compare trace ID, checksum and Kafka partition spans.

## Debugging and recovery

A delivery failure can leave an acknowledged prefix and a failed manifest. Retry with deterministic event identity.

## Interview, exercise and assessment

When may a cursor advance? After all records for the bounded request have been acknowledged. Add a source contract test for a null upstream value without turning it into zero. To check your answer, identify the input, durable output and failure boundary using a concrete project record. Use the chapter number in LEARNING_ROADMAP.md to place this exercise in the sequence.

[Official reference](https://docs.oracle.com/en/java/javase/17/docs/api/java.net.http/java/net/http/HttpClient.html)

## Keep provider evidence intact

Compare RunStore, Events and Usgs with a local manifest after .\scripts\ingest.ps1 usgs USGS-02292740. The adapter reads provider units, timestamp and feature identity. The publisher waits for a Kafka receipt. Inspect the manifest before troubleshooting a missing broker event. Check the rate guard before attempting a new request.

**Independent exercise**

Extend AdapterTest using a local response with a corrected discharge value and an unchanged reading. Assert identity across retries, a new revision for the correction, the original unit and UTC normalization. How should an HTTP 429 affect a bounded retry budget? Exercise it with a loopback stub.
