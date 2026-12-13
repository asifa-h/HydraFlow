# Follow one gauge observation

1. Start with docs/architecture/flows.md and DATA_SOURCE_CATALOG.md. The USGS code 00065 represents gauge height. The source unit travels with the SI conversion.
2. Read config/locations.json. These city coordinates are sampling points. USGS instead supplies station identifiers and geometries.
3. Open ingestion/java-producer/src/main/java/io/hydraflow/ingest. Main selects a SourceAdapter. Usgs and OpenMeteo parse source-specific tables. HttpSource handles rate limits. RunStore preserves the downloaded bytes before parsing. Events assigns a logical identity and a revision identity. Publisher records partition and offset after broker acknowledgement.
4. Compare .runtime/manifests with records in the topic. Cross-check raw_object_uri and the SHA-256 filename. Run AdapterTest for a correction and for negative gauge height.
5. In streaming/flink-jobs/src/main/java/io/hydraflow/stream, Wire preserves the source coordinates, Validation emits the failure envelope and StreamJob owns deduplication, windows and checkpoints. Inspect the two Kafka destinations for a valid reading and a malformed simulator message.
6. Use IMPLEMENTATION_STATUS.md to see which downstream boundaries currently have runtime evidence. Read docs/MASTER_SPEC.md for the complete continuation scope.

## Trace verified on 13 December 2026

In the primary project, one USGS fetch at about 05:50 UTC produced two accepted revisions. These identifiers are specific to that installation. For another run, read its own manifest and receipt.

| Boundary | Evidence |
|---|---|
| Request | Trace `1e8c507a-6f6b-41ff-acca-6752ad3a42ab` for station USGS-02292740 |
| Source bytes | SHA-256 `fe8d60f8cde4e0ef93e20e775dbfe2583bc1062b3a78010d1a35c16a442d1b26` |
| Gauge feature | `5e7e84b9-3ba8-4b1a-99ce-2fbae4d0266a` |
| Raw record | `hydro.water-level.raw`, partition 2, offset 17, key `usgs-continuous:USGS-02292740` |
| Revision | `38218a7e4920c1742081415d6805be30d3b66c41a6476ee35456e092527d0237` |
| Publication | `07d669ac-086f-491b-a535-e61330ae2467` |
| Receipt snapshots | Silver `3274452398404540943` and Gold `8091616325649612836` |

1. Inspect the manifest under .runtime/manifests. Match the digest on the raw bytes. Use the feature ID to compare original gauge height in feet with the canonical measurement, preserving approval and series information.
2. For a retained message, use `.\scripts\kafka.ps1 read -Topic hydro.water-level.raw -Partition 2 -Offset 17`. This targets one coordinate. The validated record has its own offset and carries the raw coordinate as metadata.
3. In lakehouse/segments.py, lookup finds the individual envelope and raw_base64 preserves the Kafka value bytes. The publication read one 3,194-byte validated object with two rows. Inspect serving.processed_archive for the batch. Different batches can include overlapping physical offsets after redelivery.
4. In batch/materialize.py, pending_objects selects unprocessed keys, lake merges revisions, snapshot records table versions and publish commits staged SQL facts, processing markers and the receipt. Gold selects the latest real logical samples. A later compaction produced a different current Silver snapshot with equal rows.
5. Examine the PostgreSQL row with the read-only query below. backend/api.py returns its original payload. In frontend/src/main.tsx choose Event explorer, Observed, then Inspect on the matching event. The first page can change after a new import.

```sql
SELECT event_id, logical_id, source, site, origin, kind, event_time, received,
       value, unit, payload #> '{metadata,kafka}' AS broker
FROM serving.observation
WHERE event_id = '38218a7e4920c1742081415d6805be30d3b66c41a6476ee35456e092527d0237';
```

Run `.\scripts\smoke-test.ps1 -Browser` for the latest gauge in the active project. The check matches the upstream feature, archived Kafka bytes and snapshot metadata. Engineering → Lineage reports job dependencies separately. The [analytics verification](docs/runbooks/analytics.md) compares snapshot counts using Trino.
