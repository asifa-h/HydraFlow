# Kafka, from one gauge reading to a durable log

A topic is a named stream of records. Each partition is an ordered log. An offset identifies a position within one partition. In HydraFlow, a provisional USGS gauge reading enters hydro.water-level.raw with the station and source as its key. Flink and archival consumers can read the same record at different times.

## Follow the write

Read scripts/start.ps1, infrastructure/kafka/topics.sh and Publisher.java under ingestion/java-producer. The startup script waits for the dedicated KRaft broker. The controller manages metadata, the broker writes partition logs, and the producer waits for an acknowledgement before recording the offset in a manifest. The local single replica can recover from a process restart with its volume intact. It cannot tolerate loss of the volume.

## Try it

```powershell
.\scripts\verify.ps1
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 --list
docker compose exec kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server kafka:9092 --all-groups --describe
.\scripts\ingest.ps1 simulate -Count 10 -Seed 4
```

Locate the simulator key in a partition. Compare the high watermark and the stream group's committed offset. Lag measures queued offsets. A background broker process may still be reachable before the validation job starts. If a host client cannot connect, check the advertised HOST port against .env and inspect docker compose logs kafka. Containers on the project network use kafka:9092.

## Experiment and assessment

Repeat the same seed. Compare producer offsets and event IDs. Why can two different offsets describe the same revision? Why can a partition count increase move a station key to a different partition? Explain when a consumer rebalance occurs. Implement a read-only lag report for one group. Move on to Java source parsing, then Flink state and checkpoint recovery. [Apache Kafka design](https://kafka.apache.org/44/design/design/)

## Observe a leader change

Run .\reliability-lab\verify-replication.ps1 -EnableTest independently after building the API image. Compare reliability-lab/replication.yml with docker-compose.yml. Three KRaft voters maintain metadata in this lab. Each tested partition has three replicas. Inspect replication.py for the all-acknowledgements producer and the two minimum ISR settings. Check the controller quorum before diagnosing a rejected write.

**Independent exercise**

Add a pure function to classify a captured partition state as fully replicated, writable with fewer replicas or below minimum ISR. Cover ISR sizes 3, 2 and 1 with tests. Why did broker code 19 appear only for the strict topic when one broker stopped?
