# Architecture decisions

## ADR-001 · Broker and retention

**Context.** Independent stream validation and archival require separate progress markers.

**Decision.** Use a dedicated Kafka KRaft broker, three partitions per topic and seven-day default retention.

**Alternatives considered.** A synchronous HTTP chain would couple the producer to every downstream service.

**Trade-offs.** A single broker fits the laptop and has one replica.

**Consequences.** Ordering applies within one partition. Increasing partition count can remap a station key.

**Operational implications.** Treat a broker volume loss as a restore incident and keep raw source bytes.

## ADR-002 · Streaming engine

**Context.** Validation, out-of-order event time and deduplication must run continuously.

**Decision.** Use a Java Flink DataStream with checkpointed keyed state.

**Alternatives considered.** A scheduled batch can fix late history but has no continuously maintained watermark.

**Trade-offs.** A separate coordinator and worker consume memory.

**Consequences.** Seven-day state TTL bounds local deduplication history.

**Operational implications.** Inspect completed checkpoints and perform the scoped restart experiment.

## ADR-003 · Batch engine

**Context.** Historical transforms require typed scans, revision ranking and reproducible aggregates.

**Decision.** Use PySpark with Iceberg extensions and a single local two-thread driver for development.

**Alternatives considered.** PostgreSQL alone could aggregate this demo at its present size.

**Trade-offs.** Spark has startup and shuffle costs but demonstrates portable batch plans.

**Consequences.** Heavy batch work runs in an optional profile.

**Operational implications.** Limit local parallelism and measure output on each new dataset.

## ADR-004 · Table format

**Context.** Parquet files alone do not define the current accepted set of rows.

**Decision.** Use Apache Iceberg snapshot metadata over Parquet in MinIO.

**Alternatives considered.** A file listing would require custom commit and evolution protocols.

**Trade-offs.** Metadata adds catalogue and operational dependencies.

**Consequences.** Record snapshots with each serving publication.

**Operational implications.** Read committed table metadata and retain snapshots needed for audit.

## ADR-005 · Layer ownership

**Context.** Raw inputs can be malformed and provider payloads differ.

**Decision.** Keep original bytes and Kafka envelopes in Bronze, validated revisions in Silver, latest-revision aggregates in Gold.

**Alternatives considered.** A single wide table would lose the original failed records.

**Trade-offs.** Physical bytes appear at several layers.

**Consequences.** One can rebuild downstream facts without re-fetching the provider.

**Operational implications.** Use source hashes, Kafka coordinates and snapshot IDs when debugging.

## ADR-006 · Event identity

**Context.** Provider corrections and duplicate transport deliveries require different treatment.

**Decision.** Separate logical identity from revision identity. Include source, series, type and valid time.

**Alternatives considered.** A timestamp-and-value key would collide across stations.

**Trade-offs.** Content fingerprints approximate corrections when a provider omits a revision.

**Consequences.** Different ingestion runs can share the same event ID.

**Operational implications.** Retain per-run source manifests even when a Silver row already exists.

## ADR-007 · Consumer groups

**Context.** Validation, archival and diagnostic reads have different offset policies.

**Decision.** Use independent groups for the stream and the archive. Smoke reads assign exact coordinates without commits.

**Alternatives considered.** Sharing a group would distribute records between responsibilities.

**Trade-offs.** Independent groups each consume network and disk bandwidth.

**Consequences.** A slow archiver does not determine Flink's progress.

**Operational implications.** Measure lag per group and reset only by deliberate operator action.

## ADR-008 · Catalogue

**Context.** Multiple processes need a persistent Iceberg pointer with atomic commits.

**Decision.** Use PostgreSQL JdbcCatalog and a dedicated catalogue schema with a writer role.

**Alternatives considered.** An additional REST catalogue service would add another JVM and boot dependency.

**Trade-offs.** Cross-engine compatibility requires separate verification.

**Consequences.** Catalogue backups and object bytes must be restored together.

**Operational implications.** Check metadata_location and the referenced MinIO files after restart.

## ADR-009 · Laptop deployment

**Context.** The local Docker engine has 7.61 GiB and shares host storage with other projects.

**Decision.** Split components into profiles with memory limits, and reuse pinned local images where possible.

**Alternatives considered.** An always-on complete deployment increases peak CPU, memory and disk cost.

**Trade-offs.** A user can choose which stage to run but must satisfy its dependencies.

**Consequences.** A second checkout can use a hydraflow-prefixed project name.

**Operational implications.** Check ports and available disk before independent verification runs.

## ADR-010 · Delivery guarantees

**Context.** A crash can fall between a successful external write and a Kafka checkpoint.

**Decision.** Use Kafka producer idempotence, Flink at-least-once output, coordinate-keyed archival and revision-keyed merges.

**Alternatives considered.** A global distributed transaction would span systems with incompatible transaction boundaries.

**Trade-offs.** Duplicates can appear in intermediate logs.

**Consequences.** Gold picks one version per logical measurement before aggregation.

**Operational implications.** Use the worker-restart and source-to-browser tests to assess each boundary.

## ADR-011 · Time semantics

**Context.** Forecasts, reanalysis and current gauges can be years apart in event time.

**Decision.** Retain all valid revisions; apply observation windows with bounded disorder and allowed lateness.

**Alternatives considered.** A single global arrival-time window would mix unrelated physical periods.

**Trade-offs.** Observation windows can remain open when no later observation advances time.

**Consequences.** Late events can still be represented in historical Silver and Gold.

**Operational implications.** Keep source local time for CWC and surface the assumed time zone.

## ADR-012 · Replay isolation

**Context.** An accelerated historical event must not affect live observations or warning channels.

**Decision.** Reserve a dedicated replay topic and require session identity and original timing.

**Alternatives considered.** Reusing live topics with an optional flag risks accidental aggregation.

**Trade-offs.** Replay needs independent consumers and lifecycle tracking.

**Consequences.** Normal ingestion and stream subscriptions exclude replay.

**Operational implications.** Verify topic and serving isolation before enabling replay sessions.

## ADR-013 · Environmental indicators

**Context.** A universal water-level cut-off is meaningless across vertical datums and sites.

**Decision.** Require documented source-specific reference data and report unknown when insufficient.

**Alternatives considered.** A guessed probability or cross-station threshold could mislead downstream readers.

**Trade-offs.** Some locations will have no usable classification.

**Consequences.** Official alerts must preserve source, geometry and expiry independently.

**Operational implications.** Audit thresholds and confidence inputs before publication.

## ADR-014 · Licensing and provenance

**Context.** Providers impose different attribution and access conditions.

**Decision.** Preserve source bytes, upstream identifiers and per-product catalogue records. Keep ambiguous licence metadata explicit.

**Alternatives considered.** Redistributing every download with the repository would obscure rights and increase its size.

**Trade-offs.** Clean installs require upstream access for fresh retrieval.

**Consequences.** The code licence does not relicense upstream measurements.

**Operational implications.** Check local access restrictions, official terms and dataset date coverage for each new product.

## ADR-015 · Load isolation

Use separate Compose projects with internal networks, named checkpoint storage and per-run credentials. The test profile reuses the streaming JAR and Spark job. A separate probe archives validated results in batches for reconciliation. This avoids a large number of synthetic objects in the research warehouse. Test the production archiver separately. Keep consumer controls and Docker access out of the application.

## ADR-016 · Configuration publication

Publish only source configuration, station configuration and the existing station thresholds. Project changes into a separate unreplicated schema using one transaction per Kafka coordinate. Preserve tombstones and log positions. Keep per-record provider metadata and current configuration distinct. A failed or paused connector can increase retained WAL. Cap the local slot budget and monitor slot state.

## ADR-017 · Immutable archive segments

Keep individual provider bytes and request manifests unchanged. Batch Kafka envelopes into checksummed JSON Lines with lossless base64. Object names include topic, partition, first and last offsets, UTC time bucket, sanitized source and content hash. The consumer explicitly commits next offsets only after all writes return. A crash can yield overlapping segments when poll boundaries change. Bronze merges by coordinate and Silver by event ID. The processed-object ledger advances transactionally with serving publication. Event time never gates admission. Object keys must remain immutable. An empty delta reuses the last successful receipt and its pinned snapshots. The writer limits via HYDRA_ARCHIVE_MESSAGES, HYDRA_ARCHIVE_BYTES, HYDRA_ARCHIVE_SECONDS, HYDRA_ARCHIVE_GROUP_SECONDS, HYDRA_ARCHIVE_BY_SOURCE and HYDRA_ARCHIVE_COMPRESSION are configured in compose.storage.yml.

## ADR-018 · Evidence for dataset links

Record native Airflow and Spark runs in Marquez. Emit the publication edge at the observed application boundary. Use matching dbt invocation IDs and successful model results for the Trino adapter. Retain failed wrapper events. Missing upstream edges remain visible gaps. This limits coverage but makes each reported link auditable.

## ADR-019 · Optional work and report visibility

Keep costly services behind explicit Compose profiles. The base scheduler can publish independently of Trino, quality and lineage. Store post-publication quality results with a batch UUID. Serve load and registry summaries through a restricted read-only directory and label them archived. Only a live check can report service readiness. Avoid exposing Docker controls, environment files and experiment ledgers to the API.

## ADR-020 · Satellite identity and coverage

Keep satellite estimates in a separate grid contract. A granule, cell and time interval identify the measurement. Carry the missing mask and valid cell count through aggregation. The station contract and the IMERG grid have different grains. Fixture tests use a separate catalogue and cannot populate real satellite summaries.
