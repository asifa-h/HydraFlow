# Follow one gauge observation

1. Start with docs/architecture/flows.md and DATA_SOURCE_CATALOG.md. The USGS code 00065 represents gauge height. The source unit travels with the SI conversion.
2. Read config/locations.json. These city coordinates are sampling points. USGS instead supplies station identifiers and geometries.
3. Open ingestion/java-producer/src/main/java/io/hydraflow/ingest. Main selects a SourceAdapter. Usgs and OpenMeteo parse source-specific tables. HttpSource handles rate limits. RunStore preserves the downloaded bytes before parsing. Events assigns a logical identity and a revision identity. Publisher records partition and offset after broker acknowledgement.
4. Compare .runtime/manifests with records in the topic. Cross-check raw_object_uri and the SHA-256 filename. Run AdapterTest for a correction and for negative gauge height.
5. In streaming/flink-jobs/src/main/java/io/hydraflow/stream, Wire preserves the source coordinates, Validation emits the failure envelope and StreamJob owns deduplication, windows and checkpoints. Inspect the two Kafka destinations for a valid reading and a malformed simulator message.
6. Use IMPLEMENTATION_STATUS.md to see which downstream boundaries currently have runtime evidence. Read docs/MASTER_SPEC.md for the complete continuation scope.
