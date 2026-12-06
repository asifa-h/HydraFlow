# The lakehouse

An object store keeps bytes. A lakehouse adds metadata and table operations so engines can interpret and update collections of files.

Bronze retains original responses and broker envelopes. Silver contains validated revisions. Gold summarizes the latest revision of each logical measurement.

## Follow the implementation

Read lakehouse/archive.py and batch/materialize.py. archive writes by Kafka coordinates and commits offsets after the batch. preserve_source verifies a SHA-256 before copying source bytes and the manifest.

## Run an experiment

```powershell
docker compose --profile '*' logs --tail 10 archiver
```

Pick a manifest and compare its checksum to the original source object's name.

## Debugging and recovery

A crash after an object PUT can repeat the PUT. The key identifies the same broker position. A missing source spool prevents offsets advancing.

## Interview, exercise and assessment

Which layer preserves malformed JSON? Bronze retains the original bytes, including the failed payload. Design a prefix layout that groups a station's history without a directory per tiny event. To check your answer, identify the input, durable output and failure boundary using a concrete project record. Use the chapter number in LEARNING_ROADMAP.md to place this exercise in the sequence.

[Official reference](https://iceberg.apache.org/docs/latest/)
