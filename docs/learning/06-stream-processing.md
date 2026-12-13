# Stream processing

A window groups records by event time so an operator can compute a summary while more data continues to arrive.

A watermark estimates event-time progress. An idle upstream input can hold progress back. The validation path keeps accepted history even when a live window has closed.

## Follow the implementation

Read streaming/flink-jobs/src/main/java/io/hydraflow/stream/StreamJob.java. OncePerRevision remembers event IDs for seven days. Summary groups observed records into UTC hours and returns counts and means. A dedicated output receives records beyond allowed lateness.

## Run an experiment

```powershell
docker compose --profile '*' exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 --describe --topic hydro.late-events
```

Inspect an observed reading and a reanalysis record. Determine which may enter the observation window.

## Debugging and recovery

A slow consumer increases lag. A watermark can stop without a job failure if no newer events arrive.

## Interview, exercise and assessment

Does a ten-minute watermark delay bound wall-clock latency? No. It depends on the event-time progress of active inputs. Test two series at the same time and one event delayed beyond a completed hour. To check your answer, identify the input, durable output and failure boundary using a concrete project record. Use the chapter number in LEARNING_ROADMAP.md to place this exercise in the sequence.

[Official reference](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/concepts/time/)

## Separate delay from loss

The skew run generated 509 delayed candidates but 508 distinct late-side records. Arrival time relative to the operator watermark determines that classification. The side stream supplements the main disposition. Inspect reliability-lab/workload.py and the late routing in StreamJob.java before comparing counters.

**Independent exercise**

Write a small event-time test with two partitions. Advance the watermark using an on-time reading, inject an earlier observation, then repeat its ID. Assert the main identity set separately from the late-side count. Why might the first delayed reading arrive before the watermark advances?
