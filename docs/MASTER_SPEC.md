# MASTER DEVELOPMENT SPECIFICATION

# HYDRAFLOW
## Distributed Environmental Data Engineering and Flood Intelligence Platform

## 1. Your role and responsibilities

Act as a Principal Data Engineer, Distributed Systems Architect, Senior Backend Engineer, DevOps Engineer, Database Architect and Technical Mentor.

Your responsibility is to design, implement, test, document and deliver a complete, functional, production-oriented environmental data engineering platform named **HydraFlow**, from scratch.

This is not a basic college project, dashboard application, CRUD application, AI wrapper or proof of concept containing disconnected technologies.

Build a coherent, extensible, fault-tolerant, observable and reproducible data platform that demonstrates genuine industry-standard data engineering practices.

The developer and owner of this project is a B.Tech Artificial Intelligence and Machine Learning student specializing in Data Engineering, who will study the implementation alongside development.

Therefore, prioritize:

- Technically correct implementations.
- Clean, modular and maintainable code.
- Real-world data ingestion.
- Distributed processing.
- Reliable infrastructure.
- Meaningful automated tests.
- Comprehensive technical documentation.
- Reproducible development environments.
- Educational explanations of architectural decisions.

Do not simply generate a project plan and stop. Implement the platform incrementally, execute commands, inspect logs, test integrations, resolve errors and verify working functionality.

Never claim that a component is working unless it has actually been tested.

---

## 2. Project vision

HydraFlow is a unified environmental data engineering platform designed to collect, process, validate, integrate, store and serve environmental and hydrological data from heterogeneous sources.

Environmental monitoring data is frequently distributed across multiple organizations and systems. These sources have inconsistent formats, measurement units, schemas, timestamps, availability and quality.

HydraFlow should address these challenges by providing reliable data infrastructure for environmental monitoring, historical disaster analysis and experimental flood-risk intelligence.

The primary problem is not simply predicting floods.

The primary problem is ensuring that environmental data used for decision-making is:

- Accurate
- Timely
- Consistent
- Accessible
- Traceable
- Reproducible
- Recoverable
- Reliable under failure conditions

The application must explicitly identify itself as an environmental research and decision-support prototype, not an officially validated emergency warning system.

---

## 3. Development environment and constraints

The primary development machine is a Windows laptop with:

- Approximately 16 GB physical RAM.
- Approximately 7.61 GiB memory available to Docker.
- 12 logical processors available to Docker.
- Java 17.0.12 LTS.
- Docker Desktop using Linux containers.
- Docker version 29.6.1.
- Docker Compose v5.1.4.
- Git installed.
- PowerShell as the primary terminal.
- VS Code as the primary development environment.

An existing experimental Apache Kafka 4.4.0 container named `infallible_noether` may already exist and may occupy host port 9092.

Existing unrelated Docker projects include CipherScope and FlagFraud.

CRITICAL:

- Do not delete, modify or prune unrelated Docker resources.
- Do not delete the existing experimental Kafka topic or container.
- Create a dedicated HydraFlow infrastructure environment.
- Use unique container names, networks and persistent volumes.
- Detect port conflicts before starting services.
- Provide configurable host ports.
- Use Docker Compose profiles to avoid starting all resource-intensive services simultaneously.
- Provide PowerShell-compatible setup commands.
- Support a lightweight development mode and a more complete deployment mode.
- Do not require paid cloud services, paid APIs or proprietary infrastructure to run the core platform.

Verify all dependency and connector compatibility using official documentation.

Do not blindly select the latest versions of every component. Select compatible stable versions, pin them explicitly and document the compatibility matrix.

If a particular technology is incompatible with Java 17, use an appropriate containerized runtime without unnecessarily modifying the host Java installation.

---

## 4. Mandatory system architecture

Implement the following architecture:

```text
                     HYDRAFLOW DATA SOURCES

    Weather APIs       Hydrological APIs      Historical Datasets
         |                    |                       |
    Java Producer       Source Adapters         Batch Ingestion
         |                    |                       |
         +--------- Apache Kafka --------+            |
                        |                 |            |
                        |          Raw Archival        |
                        |                 |            |
                 Apache Flink             |            |
                        |                 |            |
           +------------+-----------+     |            |
           |                        |     |            |
     Validated Events        Dead Letter Queue         |
           |                              |            |
           +------------------------------+------------+
                                          |
                              MinIO Object Storage
                                          |
                               Apache Iceberg
                              + Apache Parquet
                                          |
                          Bronze / Silver / Gold
                                          |
                                 Apache Spark
                                          |
                                Apache Airflow
                              Workflow Orchestration
                                          |
                     +--------------------+----------------+
                     |                    |                |
                   Trino                 dbt          PostgreSQL
                     |                    |            + PostGIS
                     +--------------------+----------------+
                                          |
                                    FastAPI Backend
                                          |
                              HydraFlow Control Center
```

Cross-cutting infrastructure:

- Schema Registry
- Change Data Capture
- Data Quality
- Data Lineage
- Prometheus
- Grafana
- Structured Logging
- CI/CD
- Automated Testing
- Secrets Management
- Infrastructure Health Checks

Define the exact source, destination and ownership of each data flow.

Avoid unnecessary duplicate pipelines.

Clearly distinguish real-time processing paths from scheduled batch-processing paths.

---

## 5. Mandatory real-world data sources

Do not build HydraFlow using only randomly generated data.

Implement actual data-source integrations through modular source adapters.

### Source A: Open-Meteo Weather Forecast API

Documentation:

https://open-meteo.com/en/docs

Retrieve supported environmental variables such as:

- Temperature
- Precipitation
- Rainfall
- Relative humidity
- Surface pressure
- Wind speed
- Soil moisture where available

Support configurable locations and time ranges.

Implement:

- HTTP client.
- Response parsing.
- Timeout management.
- Retry policies.
- Exponential backoff with jitter.
- Rate-limit handling.
- Incremental fetching.
- Request metadata.
- Source timestamps.
- Raw-response preservation.

Do not request the upstream API more frequently than the source data is updated.

### Source B: Open-Meteo Historical Weather API

Documentation:

https://open-meteo.com/en/docs/historical-weather-api

Use historical weather and reanalysis data for:

- Historical rainfall analysis.
- Seasonal environmental trends.
- Batch processing.
- Disaster replay.
- Historical baseline generation.
- Large-scale transformation experiments.

Support configurable historical download windows, incremental backfills and resumable downloads.

### Source C: Open-Meteo Flood API

Documentation:

https://open-meteo.com/en/docs/flood-api

Integrate modelled historical and forecast river discharge data where available.

Collect:

- Geographic coordinates.
- River discharge.
- Forecast issue time where available.
- Valid forecast time.
- Historical discharge values.
- Ensemble or uncertainty information where supported.
- Source model information.

IMPORTANT:

River discharge measured in cubic metres per second is not the same as river water level measured in metres.

Never treat modelled river discharge as actual sensor-observed water level.

Preserve the distinction between measurements, forecasts and reanalysis estimates throughout the architecture.

### Source D: National Water Data Portal of India

Official portal:

https://nwdp.nwic.gov.in/

River water-level telemetry dataset:

https://nwdp.nwic.gov.in/dataset/river-water-level-telemetry-hourly-central-water-commission-cwc

Rainfall telemetry dataset:

https://nwdp.nwic.gov.in/dataset/rainfall-cwc-telemetry-hourly

Investigate and integrate publicly accessible resources containing:

- Hourly rainfall.
- River water levels.
- River discharge.
- Hydrological station metadata.
- Reservoir information.
- Geographic identifiers.
- Basin-level environmental records.

Prioritize Tamil Nadu and relevant southern Indian river basins where suitable datasets are available.

Implement CSV, Excel, JSON and documented API ingestion as appropriate.

If an API requires credentials, institutional access or approval:

- Do not bypass restrictions.
- Implement a configurable adapter.
- Provide a documented local-file ingestion method.
- Clearly report the integration as restricted or awaiting credentials.

Verify the actual dataset fields, date ranges and licensing requirements.

Never fabricate successful downloads or source schemas.

### Source E: India Meteorological Department

Official API reference:

https://api.imd.gov.in/public/api_reference.html

Investigate documented access to:

- Weather observations.
- Rainfall forecasts.
- District-level rainfall.
- Meteorological warnings.
- Automatic weather station information.
- River basin forecasts.

Integrate only endpoints that are publicly accessible or properly authorized.

Implement source health monitoring and graceful degradation for unavailable services.

### Source F: USGS Water Data APIs

Official documentation:

https://api.waterdata.usgs.gov/docs/

Integrate actual hydrological monitoring data, including:

- Continuous water-level measurements.
- River discharge observations.
- Monitoring station metadata.
- Daily aggregated observations.
- Measurement quality information.

Prefer the currently supported USGS OGC APIs.

Handle pagination, API limits, station discovery, measurement units and provisional data flags.

Use USGS as a reliable additional source of observed hydrological measurements.

### Source G: National Weather Service API

Documentation:

https://www.weather.gov/documentation/services-web-api

Where accessible, ingest:

- Official weather alerts.
- Observations.
- Forecast information.
- Alert severity and expiry.
- Geographic alert coverage.

Clearly distinguish official upstream alerts from experimental HydraFlow-generated indicators.

### Source H: Optional satellite rainfall integration

Investigate NASA GPM IMERG precipitation datasets and other publicly accessible satellite-based environmental products.

Implement an optional adapter supporting:

- NetCDF.
- HDF5.
- GeoTIFF where applicable.
- Geospatial rainfall aggregation.
- Satellite observation timestamps.

This integration must not block the mandatory core platform.

### Source I: Controlled environmental sensor simulator

Build a realistic Java-based synthetic sensor simulator for performance testing and controlled experiments.

Simulate:

- River water-level sensors.
- Rainfall monitoring stations.
- Reservoir discharge sensors.
- Normal environmental fluctuations.
- Sudden increases in water levels.
- Missing readings.
- Duplicate events.
- Malformed JSON.
- Invalid measurement units.
- Delayed events.
- Out-of-order events.
- Sensor downtime.
- Network interruptions.
- Sudden traffic spikes.
- Clock drift.
- Schema changes.

Support deterministic random seeds.

Allow configurable:

- Number of sensors.
- Events per second.
- Geographic regions.
- Measurement ranges.
- Failure percentages.
- Experiment duration.

Provide CLI options for generating datasets ranging from hundreds of events to millions of events.

Every simulated record must be explicitly labelled as synthetic.

Synthetic data must never be presented as real environmental observations.

### Data-source catalogue

Create a centralized source registry containing:

- Source identifier.
- Source organization.
- Dataset name.
- Documentation URL.
- License and attribution.
- Authentication requirements.
- Data format.
- Update frequency.
- Geographic coverage.
- Measurement types.
- Access status.
- Last successful ingestion.
- Last ingestion failure.
- Freshness status.
- Data quality information.

Build a source connectivity test for every implemented adapter.

Do not mark an adapter as fully integrated until a real sample has been retrieved and parsed successfully.

---

## 6. Geographic coverage

Start with configurable monitoring locations in Tamil Nadu, particularly:

- Chennai.
- Coimbatore.
- Cuddalore.
- Tiruchirappalli.
- Thanjavur.
- Madurai.
- Tirunelveli.
- Nagapattinam.

Investigate relevant river systems, including:

- Adyar.
- Cooum.
- Kosasthalaiyar.
- Cauvery.
- Vaigai.
- Tamirabarani.

Do not invent monitoring stations, station IDs, river gauge thresholds or actual sensor measurements.

Use authentic source-provided station metadata.

Clearly label manually configured geographic sampling points as sampling locations rather than official monitoring stations.

Make the platform geographically extensible beyond India.

---

## 7. Event schema and data contracts

Design a versioned canonical environmental event schema.

Example:

```json
{
  "event_id": "unique-deterministic-event-id",
  "schema_version": "1.0.0",
  "source": "source-identifier",
  "source_type": "api",
  "data_origin": "observed",
  "sensor_id": "station-identifier",
  "event_type": "river_water_level",
  "event_time": "2026-01-01T10:30:00Z",
  "ingestion_time": "2026-01-01T10:30:05Z",
  "forecast_issue_time": null,
  "forecast_valid_time": null,
  "location": {
    "latitude": 13.0827,
    "longitude": 80.2707,
    "district": "Chennai",
    "state": "Tamil Nadu",
    "country": "India",
    "basin_id": null
  },
  "measurement": {
    "value": 4.7,
    "unit": "m",
    "original_value": 470,
    "original_unit": "cm",
    "reference_datum": null
  },
  "quality": {
    "status": "unvalidated",
    "flags": []
  },
  "metadata": {
    "is_synthetic": false,
    "trace_id": "trace-identifier",
    "raw_object_uri": null,
    "source_record_id": null
  }
}
```

This is an illustrative schema, not an actual observation.

Use deterministic event identity where possible to support idempotent ingestion.

Preserve upstream revision identifiers when sources publish corrected measurements.

Maintain:

- JSON Schema or Avro schema definitions.
- Schema version history.
- Backward compatibility tests.
- Schema Registry integration.
- Data contracts per source.
- Clearly defined required and nullable fields.

Preserve raw upstream payloads independently of canonical transformations.

Do not assume that identical timestamps and values automatically represent duplicate events.

---

## 8. Apache Kafka streaming infrastructure

Build a dedicated Kafka deployment using KRaft mode.

Use a single-broker development configuration.

Provide an optional multi-broker configuration for replication and fault-tolerance experiments.

Create and configure topics such as:

```text
hydro.weather.raw
hydro.rainfall.raw
hydro.water-level.raw
hydro.river-discharge.raw
hydro.reservoir.raw
hydro.official-alerts.raw
hydro.station-metadata
hydro.environment.validated
hydro.environment.aggregated
hydro.risk.indicators
hydro.dead-letter
hydro.late-events
hydro.replay.events
hydro.pipeline.audit
hydro.cdc.stations
hydro.cdc.thresholds
```

Implement:

- Appropriate partition counts.
- Configurable retention.
- Compression.
- Record keys.
- Producer acknowledgements.
- Idempotent producer configuration.
- Delivery failure handling.
- Consumer groups.
- Consumer lag monitoring.
- Offset management.
- Controlled replay.
- Topic initialization scripts.
- Broker health checks.
- Topic configuration documentation.

Use source-aware station identifiers as record keys where per-station ordering is required.

Document the impact of increasing partition counts on keyed partition assignment.

Do not assume one partition per sensor.

Do not claim global ordering across partitions.

Implement separate consumers or consumer groups for:

- Stream processing.
- Raw data archival.
- Operational analytics.
- Experimental replay.

Provide Kafka administration scripts and learning experiments for:

- Listing topics.
- Describing partitions.
- Inspecting leaders and replicas.
- Publishing events.
- Consuming events.
- Inspecting consumer groups.
- Measuring lag.
- Resetting offsets safely.
- Demonstrating rebalancing.

Do not automatically reset offsets or delete topics in normal startup scripts.

---

## 9. Java ingestion service

Build the primary streaming ingestion service using Java and Maven.

Organize the code into meaningful packages.

Implement:

- Source adapter interfaces.
- HTTP source clients.
- Kafka producer service.
- Event serialization.
- Configuration management.
- Scheduled polling.
- Retry management.
- Structured logging.
- Metrics collection.
- Graceful shutdown.
- Exception handling.
- Delivery callbacks.
- Raw-response preservation.
- Duplicate-prevention mechanisms.
- Ingestion run manifests.

Use environment variables and configuration files.

Include comprehensive JUnit tests.

Where feasible, use Testcontainers for Kafka integration tests.

Do not put the entire ingestion application into a single Java class.

Document the purpose of each major class and dependency.

Provide one-command examples for running individual source adapters.

---

## 10. Apache Flink real-time processing

Build an actual Apache Flink streaming application.

Use Java DataStream API for the primary streaming pipeline.

Implement:

### Parsing and validation

- Deserialize incoming records.
- Validate required fields.
- Validate schema versions.
- Check record-key and payload-ID consistency.
- Validate geographic coordinates.
- Validate measurement units.
- Detect malformed JSON.
- Detect impossible measurements.
- Handle missing values.
- Detect stale readings.

Avoid globally rejecting negative water levels because some reference datums can legitimately produce negative values.

Use measurement-specific validation rules.

### Real-time transformations

- Standardize units.
- Normalize timestamps.
- Enrich events with station metadata.
- Attach geographic metadata.
- Attach data quality flags.
- Calculate environmental indicators.
- Route records to appropriate outputs.

### Event-time processing

Implement:

- Event time.
- Processing time.
- Watermarks.
- Bounded out-of-orderness.
- Idle partition handling.
- Tumbling windows.
- Sliding windows.
- Configurable lateness.
- Late-event routing.
- Historical correction mechanisms.

### Stateful processing

Implement:

- Keyed state.
- State TTL.
- Stateful deduplication.
- Rolling measurements.
- Station-specific aggregation.
- State recovery.

### Fault tolerance

Implement and test:

- Checkpointing.
- Savepoints.
- Restart strategies.
- Persistent checkpoint storage.
- Backpressure handling.
- Recovery from worker failure.

Provide a precise explanation of delivery guarantees at each source and sink.

Do not claim end-to-end exactly-once processing merely because Flink checkpointing is enabled.

Use transactional sinks or idempotent write strategies where appropriate and verify their actual behaviour.

### Dead Letter Queue

Create a structured dead-letter envelope containing:

- Original raw event.
- Error code.
- Validation failure reason.
- Source.
- Original topic.
- Original partition.
- Original offset.
- Failure timestamp.
- Retry count.
- Schema version.
- Trace identifier.

Malformed events must not crash the entire pipeline.

Provide an audited mechanism for inspecting, correcting and selectively replaying quarantined records.

Do not automatically replay the same permanently invalid event indefinitely.

---

## 11. Data lakehouse architecture

Implement a real data lakehouse using:

- MinIO S3-compatible object storage.
- Apache Iceberg.
- Apache Parquet.
- A compatible persistent Iceberg catalog.

Select and document a catalog implementation that works consistently with the chosen Spark, Trino and Flink integrations.

Implement three storage layers.

### Bronze layer

Store immutable raw source data.

Preserve:

- Original payloads.
- Source identifiers.
- Ingestion timestamps.
- Original filenames.
- Checksums.
- Request metadata.
- Kafka metadata where applicable.
- Data-source provenance.

Organize storage using a consistent partitioning strategy.

Example:

```text
bronze/
  source=open-meteo/
    dataset=historical-weather/
      ingestion_date=YYYY-MM-DD/
```

### Silver layer

Create standardized, validated and deduplicated data.

Include:

- Normalized environmental observations.
- Standardized measurement units.
- Consistent timestamps.
- Station metadata.
- Quality flags.
- Geographic attributes.
- Original-record references.

Use Apache Iceberg tables backed by Parquet where appropriate.

### Gold layer

Create analytical datasets optimized for business intelligence.

Examples:

- Hourly rainfall summaries.
- Daily rainfall accumulation.
- Station-level water-level trends.
- Basin-level discharge statistics.
- Seasonal rainfall baselines.
- Historical extreme-event summaries.
- Environmental data freshness reports.
- Data quality summaries.
- Experimental flood-risk indicators.

Implement and demonstrate:

- Table snapshots.
- Time travel.
- Schema evolution.
- Partition evolution.
- Incremental processing.
- Small-file compaction.
- Snapshot expiration policies.
- Safe orphan-file maintenance.

Never run destructive lakehouse maintenance automatically without an appropriate retention policy.

---

## 12. Apache Spark batch processing

Implement PySpark batch pipelines.

Support:

- Historical dataset ingestion.
- CSV, JSON and Parquet processing.
- Schema enforcement.
- Missing-value analysis.
- Duplicate detection.
- Data joins.
- Window functions.
- Historical aggregations.
- Seasonal baselines.
- Partitioned writes.
- Incremental loads.
- Idempotent reprocessing.
- Late-arriving batch corrections.

Create a benchmarking module comparing:

- CSV versus Parquet.
- Different partition counts.
- Partition pruning.
- Broadcast joins where appropriate.
- Shuffle-heavy operations.
- Compaction effects.
- Incremental versus full reprocessing.

Measure actual execution time and resource usage.

Do not invent benchmark results.

Document how Spark performs:

- Lazy evaluation.
- DAG execution.
- Transformations and actions.
- Partitioning.
- Shuffling.
- Predicate pushdown.
- Query optimization.

---

## 13. Apache Airflow orchestration

Implement real Airflow DAGs for scheduled workflows.

Suggested DAGs:

```text
historical_weather_ingestion
nwdp_dataset_ingestion
usgs_observation_backfill
station_metadata_refresh
bronze_to_silver_processing
silver_to_gold_aggregation
data_quality_validation
environmental_baseline_refresh
lakehouse_maintenance
source_health_monitoring
daily_platform_summary
historical_disaster_replay
```

Implement:

- Task dependencies.
- Configurable schedules.
- Retries.
- Execution timeouts.
- Catchup settings.
- Backfilling.
- Idempotent tasks.
- Failure reporting.
- Parameterized DAG runs.
- Execution logs.
- Data freshness checks.

Use Airflow for batch and scheduled orchestration.

Do not incorrectly use Airflow as the real-time stream processing engine.

Long-running Kafka and Flink services should have appropriate independent lifecycle management.

Provide lightweight local Airflow configuration.

---

## 14. PostgreSQL and analytical data modelling

Implement PostgreSQL with PostGIS where appropriate.

Create dimensional and operational data models.

Suggested dimension tables:

```text
dim_station
dim_location
dim_date
dim_time
dim_source
dim_measurement_type
dim_river_basin
dim_sensor
```

Suggested fact tables:

```text
fact_environmental_observation
fact_rainfall_hourly
fact_water_level
fact_river_discharge
fact_environmental_indicator
fact_data_quality
fact_pipeline_execution
fact_source_freshness
```

Operational tables:

```text
monitoring_stations
station_thresholds
source_registry
ingestion_runs
pipeline_runs
replay_sessions
alert_history
quarantined_events
audit_logs
```

Implement:

- Primary keys.
- Foreign keys.
- Unique constraints.
- Appropriate indexes.
- Time-based partitioning where justified.
- Upsert mechanisms.
- Idempotent loading.
- Transaction management.
- Database migrations.
- Connection pooling.
- Geospatial queries.
- Appropriate timestamp types.
- Slowly changing dimensions where meaningful.

Provide ER diagrams and data dictionaries.

Explain the grain of each fact table.

Do not create dimension tables merely to increase the number of tables.

---

## 15. Trino and dbt analytics engineering

Integrate Trino for querying Iceberg lakehouse tables.

Provide SQL queries for:

- Regional rainfall trends.
- Hourly environmental aggregations.
- Historical comparisons.
- Station-level environmental measurements.
- Source freshness.
- Data quality analysis.
- Time-window analysis.
- Environmental threshold breaches.

Implement dbt models for appropriate analytical transformations.

Organize the models into:

```text
staging/
intermediate/
marts/
```

Implement:

- Incremental models.
- Schema tests.
- Unique tests.
- Not-null tests.
- Relationship tests.
- Accepted-value tests.
- Source freshness checks.
- Model documentation.
- Data dependency graphs.

Use compatible dbt adapters.

Clearly define the responsibility of dbt relative to Spark and Flink to avoid unnecessary duplicate transformations.

---

## 16. Change Data Capture with Debezium

Implement Change Data Capture for operational PostgreSQL tables.

Use cases:

- Monitoring station metadata changes.
- Station activation and deactivation.
- Threshold configuration changes.
- Source registry changes.

Implement:

- PostgreSQL logical replication.
- Kafka Connect.
- Debezium connector configuration.
- Initial snapshots.
- Incremental change events.
- Insert, update and delete handling.
- CDC event schema.
- Tombstone handling where applicable.
- Idempotent downstream processing.

Demonstrate that modifying station metadata in PostgreSQL can propagate through Kafka and update the relevant downstream representation.

Avoid CDC feedback loops.

Do not use CDC where ordinary batch ingestion is more appropriate.

---

## 17. Data quality engineering

Create a comprehensive data quality framework.

Use Great Expectations for supported batch validations and custom Java/Flink rules for streaming validations.

Quality dimensions:

- Completeness.
- Validity.
- Uniqueness.
- Accuracy where reference data exists.
- Consistency.
- Timeliness.
- Integrity.
- Freshness.

Implement configurable validation rules for:

- Invalid coordinates.
- Missing station identifiers.
- Invalid measurement units.
- Invalid timestamps.
- Stale observations.
- Impossible rainfall measurements.
- Malformed records.
- Schema incompatibility.
- Key and payload mismatch.
- Duplicate events.
- Unexpected data-volume changes.
- Sudden sensor inactivity.

Distinguish between hard validation failures and suspicious but potentially valid environmental anomalies.

Do not discard extreme environmental readings merely because they are statistically unusual.

Calculate quality scores per source, station, pipeline and time interval.

Provide a visual data quality monitoring interface.

Record validation results and failure reasons.

---

## 18. Signature feature: Historical disaster replay engine

This should be one of HydraFlow's most distinctive engineering capabilities.

Build a historical event replay engine that replays archived environmental data through Kafka and Flink as if an environmental event were occurring in real time.

Investigate available historical datasets for events such as:

- Chennai floods of 2015.
- Kerala floods of 2018.
- Cyclone Michaung-related flooding in 2023.

Use actual historical datasets where available and document their completeness.

If actual sensor observations are unavailable, use verified weather reanalysis, modelled discharge or explicitly labelled synthetic scenarios.

Never fabricate historical disaster measurements.

Replay functionality:

- Select event or date range.
- Select geographic region.
- Select data sources.
- Choose playback speed.
- Start, pause, resume and stop.
- Reset replay session.
- View replay progress.
- Track event-time progression.
- Inspect generated indicators.
- Compare historical and replayed outputs.

Support replay speeds such as:

```text
1x
10x
60x
120x
```

Preserve original measurement timestamps.

Maintain separate replay timing metadata.

Use dedicated replay topics, namespaces or isolated execution environments.

Replay events must never contaminate live environmental observations or operational alerts.

Support deterministic reproducibility of historical experiments.

---

## 19. Signature feature: Fault injection and reliability laboratory

Build an engineering experimentation module allowing controlled simulation of infrastructure and data failures.

Implement safe, allowlisted scenarios:

- Kafka consumer interruption.
- Flink worker restart.
- Temporary PostgreSQL unavailability.
- Source API timeout.
- Source API rate limiting.
- Duplicate event injection.
- Malformed JSON injection.
- Late-event injection.
- Data skew.
- Traffic bursts.
- Schema incompatibility.
- Sensor downtime.

For each experiment, measure:

- Recovery time.
- Consumer lag.
- Processing throughput.
- Processing latency.
- Data duplication.
- Missing records.
- Checkpoint recovery.
- Error rate.
- Data quality changes.

Create an experiment report containing:

- Experiment configuration.
- Expected behaviour.
- Actual behaviour.
- Logs.
- Metrics.
- Pass/fail status.
- Recovery mechanism.

Fault-injection functionality must be restricted to local development or an explicitly enabled isolated test environment.

Do not expose arbitrary shell execution or uncontrolled Docker commands through the frontend.

---

## 20. Environmental risk intelligence

Implement an explainable, experimental environmental indicator system.

Use deterministic, configurable rules based on:

- Recent rainfall accumulation.
- Rate of water-level increase.
- Historical rainfall percentiles.
- River discharge anomalies.
- Station-specific reference thresholds.
- Data freshness.
- Data confidence.
- Source availability.

Potential indicator statuses:

```text
NORMAL
WATCH
ELEVATED
HIGH
UNKNOWN
```

Provide clear explanations for every generated indicator.

Example:

```text
Station indicator: ELEVATED

Contributing factors:
- Increasing water level over the previous hour.
- Rainfall above the historical baseline.
- Recent discharge increase.
- Observation freshness within configured limits.
```

Do not invent scientifically validated flood probabilities.

Do not present experimental scores as official emergency warnings.

If required observations are missing, stale or insufficient, return an unknown or low-confidence status.

Keep official government alerts separate from HydraFlow-generated indicators.

Machine learning is optional and must not delay the core data platform.

---

## 21. Observability and data lineage

Implement Prometheus metrics and Grafana dashboards.

Monitor:

- Kafka producer throughput.
- Kafka consumer lag.
- Events ingested per second.
- Events processed per second.
- Processing latency.
- End-to-end latency.
- Failed records.
- Dead-letter volume.
- Source API response time.
- Source API failures.
- Data freshness.
- Flink checkpoint duration.
- Checkpoint failures.
- Spark execution statistics.
- Airflow task failures.
- Database connectivity.
- Container CPU and memory utilization.
- Storage growth.
- Pipeline availability.

Use structured logs with correlation or trace identifiers.

Implement OpenLineage integration and Marquez where compatible.

Document lineage coverage and any unsupported integrations.

Provide traceability from analytical records back to:

- Source dataset.
- Ingestion run.
- Kafka record metadata where applicable.
- Raw storage object.
- Transformation job.
- Silver and gold tables.
- Schema version.
- Relevant quality checks.

Distinguish dataset-level lineage from record-level provenance.

Do not claim that OpenLineage automatically provides complete record-level lineage.

---

## 22. Backend API

Build a modular FastAPI backend.

Suggested API groups:

```text
/api/v1/health
/api/v1/sources
/api/v1/stations
/api/v1/observations
/api/v1/rainfall
/api/v1/water-levels
/api/v1/discharge
/api/v1/indicators
/api/v1/official-alerts
/api/v1/analytics
/api/v1/data-quality
/api/v1/pipelines
/api/v1/lineage
/api/v1/replay
/api/v1/experiments
/api/v1/metrics
/api/v1/system
```

Implement:

- Pydantic validation.
- Pagination.
- Filtering.
- Geographic filtering.
- Date-range queries.
- Consistent error responses.
- Database connection pooling.
- Appropriate timeouts.
- OpenAPI documentation.
- Structured logging.
- Request correlation IDs.
- Authentication for administrative operations.
- Role-based access where applicable.
- Restricted CORS.
- Rate limiting where appropriate.
- Secure configuration.

Use Server-Sent Events or WebSockets for lightweight real-time interface updates where justified.

Never expose database or broker credentials to the browser.

Provide liveness and readiness endpoints.

---

## 23. Frontend: HydraFlow Control Center

Build a professional environmental data engineering control center using:

- React.
- TypeScript.
- Vite.
- Tailwind CSS.
- Suitable charting libraries.
- MapLibre GL JS.

The frontend must consume actual backend APIs.

Do not hardcode impressive-looking fake dashboard statistics.

### Design direction

Create a professional infrastructure monitoring interface inspired by modern data observability platforms and environmental intelligence command centers.

Use:

- Deep navy backgrounds.
- Muted blue and cyan accents.
- Clear environmental severity colors.
- Subtle borders.
- Professional typography.
- Responsive layouts.
- Accessible contrast.
- Dense but readable technical visualizations.

Avoid:

- Excessive gradients.
- Unnecessary glassmorphism.
- Oversized headings.
- Decorative AI-generated illustrations.
- Excessive animations.
- Generic template dashboards.

### Required application pages

1. Platform Overview
2. Live Environmental Map
3. Data Source Catalogue
4. Monitoring Stations
5. Real-Time Event Explorer
6. Pipeline Architecture
7. Kafka Monitoring
8. Stream Processing Monitor
9. Data Lakehouse Explorer
10. Historical Analytics
11. Data Quality Center
12. Dead Letter Inspector
13. Disaster Replay Studio
14. Reliability Laboratory
15. Environmental Indicators
16. Data Lineage Explorer
17. System Health
18. Configuration and Settings

Implement pages incrementally after their corresponding backend functionality exists.

### Platform overview

Display actual:

- Events ingested.
- Active sources.
- Available monitoring stations.
- Pipeline status.
- Consumer lag.
- Data quality scores.
- Data freshness.
- Processing throughput.
- Environmental indicators.
- Active replay sessions.

### Live environmental map

Display actual source-provided monitoring stations and configured sampling locations.

Support:

- Station markers.
- Geographic filters.
- Basin boundaries where licensed data is available.
- Rainfall visualization.
- Station details.
- Historical measurement charts.
- Source identification.
- Freshness indicators.

Clearly distinguish observed, forecast, reanalysis and simulated data.

### Event explorer

Display:

- Event ID.
- Event type.
- Source.
- Record key.
- Kafka topic.
- Partition.
- Offset.
- Measurement value.
- Event time.
- Ingestion time.
- Quality status.
- Raw payload.

Support searching and filtering.

### Pipeline architecture

Display the actual processing components and their observed health statuses.

Do not visually label disconnected or unimplemented services as healthy.

### Data lakehouse explorer

Display:

- Bronze, Silver and Gold layers.
- Available tables.
- Schemas.
- Snapshot history.
- Storage size.
- Record counts where available.
- Last update time.
- Source provenance.

### Dead Letter Inspector

Show rejected records, failure reasons and validation metadata.

Support authorized correction and replay workflows with audit history.

### Disaster Replay Studio

Provide:

- Historical event selection.
- Date-range controls.
- Playback-speed selection.
- Playback timeline.
- Live replay metrics.
- Environmental charts.
- Processing status.
- Comparison views.

### Reliability Laboratory

Provide safe experiment selection and display the actual measured results.

### Educational architecture explorer

Add an optional learning mode that explains:

- What each technology does.
- Why it exists in HydraFlow.
- What data enters it.
- What data leaves it.
- Which source files implement it.
- What happens when it fails.

This feature should serve as an interactive guide to the project's data engineering architecture.

---

## 24. Repository structure

Create a clean monorepo using an architecture similar to:

```text
hydraflow/
|
|-- README.md
|-- LICENSE
|-- CONTRIBUTING.md
|-- AGENTS.md
|-- .gitignore
|-- .env.example
|-- docker-compose.yml
|
|-- infrastructure/
|   |-- kafka/
|   |-- flink/
|   |-- spark/
|   |-- airflow/
|   |-- minio/
|   |-- iceberg/
|   |-- postgres/
|   |-- trino/
|   |-- debezium/
|   |-- schema-registry/
|   |-- prometheus/
|   |-- grafana/
|
|-- ingestion/
|   |-- java-producer/
|   |-- source-adapters/
|   |-- batch-ingestion/
|   |-- sensor-simulator/
|
|-- streaming/
|   |-- flink-jobs/
|   |-- transformations/
|   |-- validation/
|   |-- state-management/
|
|-- batch/
|   |-- spark-jobs/
|   |-- historical-processing/
|   |-- benchmarks/
|
|-- orchestration/
|   |-- dags/
|   |-- plugins/
|
|-- lakehouse/
|   |-- catalog/
|   |-- schemas/
|   |-- maintenance/
|
|-- analytics/
|   |-- dbt/
|   |-- sql/
|   |-- data-models/
|
|-- cdc/
|   |-- connectors/
|   |-- configuration/
|
|-- data-quality/
|   |-- expectations/
|   |-- rules/
|   |-- reports/
|
|-- replay-engine/
|-- reliability-lab/
|-- backend/
|-- frontend/
|
|-- schemas/
|   |-- avro/
|   |-- json/
|
|-- datasets/
|   |-- manifests/
|   |-- samples/
|   |-- README.md
|
|-- scripts/
|   |-- setup.ps1
|   |-- start.ps1
|   |-- stop.ps1
|   |-- verify.ps1
|   |-- download-data.ps1
|   |-- smoke-test.ps1
|
|-- tests/
|   |-- unit/
|   |-- integration/
|   |-- end-to-end/
|   |-- load/
|
|-- docs/
|   |-- architecture/
|   |-- learning/
|   |-- adr/
|   |-- runbooks/
|   |-- data-dictionary/
|   |-- diagrams/
|
|-- .github/
    |-- workflows/
```

Adapt this structure where necessary to maintain clean module boundaries.

Do not create dozens of empty directories or placeholder files merely to imitate a large enterprise repository.

---

## 25. Docker and infrastructure management

Use Docker Compose as the primary local deployment mechanism.

Provide modular profiles such as:

```text
core
streaming
lakehouse
batch
orchestration
analytics
cdc
observability
lineage
frontend
```

Provide a tested dependency graph for each profile.

Implement:

- Named networks.
- Persistent volumes.
- Health checks.
- Resource limits where supported.
- Restart policies.
- Dependency readiness.
- Service initialization.
- Configurable ports.
- Separate development configuration.
- Secrets through environment variables or appropriate secret files.

Create PowerShell scripts for:

- Prerequisite verification.
- Environment initialization.
- Service startup.
- Service shutdown.
- Infrastructure health verification.
- Dataset downloads.
- Sample event generation.
- Smoke testing.
- Demo execution.

Do not use `docker system prune` or destructive volume-removal commands automatically.

Provide explicit, project-scoped reset commands with confirmation safeguards.

Measure memory usage during testing.

Keep the default local development configuration compatible with the available laptop resources.

Provide a separate full deployment configuration for machines with greater resources.

---

## 26. Security requirements

Implement production-oriented security practices.

- Never commit real credentials.
- Provide `.env.example` containing placeholders.
- Use least-privilege database roles.
- Protect administrative APIs.
- Validate all inputs.
- Restrict network exposure.
- Use configurable authentication.
- Protect destructive operations.
- Avoid unsafe shell execution.
- Prevent SQL injection.
- Prevent arbitrary file access.
- Restrict external source URLs to approved configurations.
- Apply appropriate dependency and container vulnerability scanning.
- Document plaintext local-development connections.
- Document TLS, authentication and secret-management requirements for real production deployments.

Ensure raw API responses and logs do not accidentally expose access tokens.

---

## 27. Testing and verification

Every core module must contain meaningful tests.

### Unit testing

Test:

- Event serialization.
- Schema validation.
- Unit conversion.
- Timestamp normalization.
- Event identity.
- Duplicate detection.
- Source response parsing.
- Risk indicator calculations.
- Retry behaviour.

### Integration testing

Test:

- Java producer to Kafka.
- Kafka to Flink.
- Flink validation outputs.
- Dead-letter routing.
- Kafka archival.
- Spark to Iceberg.
- Trino to Iceberg.
- PostgreSQL loading.
- Airflow task execution.
- CDC propagation.
- Backend API queries.

### End-to-end testing

Verify the complete pipeline:

```text
Real data source
    -> Ingestion
    -> Kafka
    -> Processing
    -> Storage
    -> Query
    -> Backend
    -> Frontend
```

Use a separately identified deterministic synthetic fixture for repeatable automated tests.

### Failure testing

Verify:

- Consumer restart.
- Processing worker interruption.
- Duplicate event handling.
- Invalid JSON handling.
- Delayed event handling.
- Database recovery.
- Upstream source unavailability.

### Performance testing

Provide configurable test workloads:

```text
1,000 events
10,000 events
100,000 events
1,000,000 events
10,000,000 events
```

Only execute resource-intensive workloads when explicitly enabled.

Collect real metrics for:

- Throughput.
- Latency percentiles.
- Consumer lag.
- Recovery time.
- CPU utilization.
- Memory utilization.
- Storage utilization.
- Duplicate records.
- Missing records.

Suggested stretch targets:

- Process 1,000 synthetic events per second.
- Process up to 10 million historical records.
- Maintain low processing latency under a documented workload.
- Prevent duplicate canonical records under tested failure scenarios.

Treat these as benchmark goals, not achieved results.

Record the hardware configuration, test duration and workload for every published benchmark.

---

## 28. GitHub Actions and CI/CD

Create GitHub Actions workflows for:

- Java builds.
- Maven tests.
- Python linting.
- Python tests.
- TypeScript checks.
- Frontend builds.
- Docker configuration validation.
- Schema compatibility checks.
- SQL validation.
- Dependency scanning.
- Lightweight integration tests.
- Documentation validation.

Avoid starting the entire enterprise stack on every commit.

Use targeted workflows based on changed modules where appropriate.

Maintain a clean Git history with meaningful commits.

Do not push to remote repositories, publish containers or deploy paid infrastructure without explicit authorization.

---

## 29. Learning documentation requirements

This requirement is mandatory because the project owner is learning Data Engineering.

For every major technology, create an individual learning document.

Suggested files:

```text
docs/learning/01-data-engineering-foundations.md
docs/learning/02-docker-infrastructure.md
docs/learning/03-apache-kafka.md
docs/learning/04-java-ingestion.md
docs/learning/05-apache-flink.md
docs/learning/06-stream-processing.md
docs/learning/07-data-lakehouse.md
docs/learning/08-apache-iceberg.md
docs/learning/09-apache-spark.md
docs/learning/10-apache-airflow.md
docs/learning/11-data-modelling.md
docs/learning/12-dbt.md
docs/learning/13-trino.md
docs/learning/14-change-data-capture.md
docs/learning/15-data-quality.md
docs/learning/16-observability.md
docs/learning/17-data-lineage.md
docs/learning/18-production-engineering.md
```

Every learning document must contain:

1. What the technology is.
2. What problem it solves.
3. Why HydraFlow needs it.
4. How it communicates with other components.
5. Its internal architecture.
6. Important terminology.
7. Relevant source files.
8. Explanation of major functions and classes.
9. Configuration walkthrough.
10. Commands to execute independently.
11. Practical experiments.
12. Common errors and debugging methods.
13. What happens when the component fails.
14. Technical interview questions.
15. Independent implementation exercises.
16. A short assessment.
17. Suggested learning order.
18. Official documentation references.

Explain concepts in beginner-friendly language before introducing advanced details.

Create a separate `PROJECT_WALKTHROUGH.md` that guides the student through the entire codebase in dependency order.

Include references to actual repository paths.

Do not write vague documentation that is disconnected from the implementation.

---

## 30. Architecture Decision Records

Create Architecture Decision Records documenting major choices.

Examples:

```text
ADR-001: Why Kafka was selected
ADR-002: Why Flink is used for stream processing
ADR-003: Why Spark is used for batch processing
ADR-004: Why Iceberg was selected
ADR-005: Bronze, Silver and Gold layer boundaries
ADR-006: Event identity and deduplication
ADR-007: Consumer group design
ADR-008: Lakehouse catalog selection
ADR-009: Local resource optimization
ADR-010: Delivery guarantees
ADR-011: Event-time processing strategy
ADR-012: Historical replay isolation
ADR-013: Environmental indicator limitations
ADR-014: Source licensing and provenance
```

Each ADR must include:

- Context.
- Decision.
- Alternatives considered.
- Trade-offs.
- Consequences.
- Operational implications.

---

## 31. Mandatory development phases

Do not attempt to generate the entire repository in one unverified operation.

Work sequentially through the following phases.

### Phase 0: Architecture and environment

- Inspect the workspace.
- Verify prerequisites.
- Check port conflicts.
- Verify dependency compatibility.
- Design the architecture.
- Initialize the repository.
- Create implementation milestones.
- Create `AGENTS.md`.
- Create `IMPLEMENTATION_STATUS.md`.

### Phase 1: Real data ingestion

- Start dedicated Kafka infrastructure.
- Implement real API adapters.
- Implement Java Kafka producer.
- Implement the sensor simulator.
- Verify actual event delivery.

### Phase 2: Real-time stream processing

- Deploy Flink.
- Implement validation.
- Implement transformations.
- Implement dead-letter routing.
- Implement event-time processing.
- Verify checkpoint recovery.

### Phase 3: Data storage

- Deploy MinIO.
- Configure the Iceberg catalog.
- Implement raw archival.
- Create Bronze, Silver and Gold tables.
- Verify persistent storage.

### Phase 4: Batch processing and orchestration

- Implement Spark jobs.
- Implement historical ingestion.
- Implement Airflow DAGs.
- Verify backfilling and scheduled execution.

### Phase 5: Data serving and analytics

- Implement PostgreSQL models.
- Implement data-serving pipelines.
- Configure Trino.
- Implement dbt models.
- Verify analytical queries.

### Phase 6: Backend and frontend

- Implement FastAPI.
- Implement functional React interface.
- Integrate actual pipeline data.
- Verify environmental monitoring pages.

### Phase 7: Advanced engineering

- Implement Debezium.
- Implement Schema Registry.
- Implement advanced data quality.
- Implement OpenLineage.
- Implement monitoring.
- Implement replay.
- Implement failure experimentation.

### Phase 8: Final verification

- Execute end-to-end tests.
- Execute smoke tests.
- Resolve integration failures.
- Measure performance.
- Complete documentation.
- Prepare GitHub presentation materials.
- Verify clean-start reproducibility.

Do not prioritize frontend development ahead of the core data pipeline.

---

## 32. Deadline and feature prioritization

The project owner wants a functional and demonstrable platform by December 18, 2026.

Prioritize delivery in the following order.

### P0: Must work

- At least two verified real-world data-source integrations.
- Java ingestion service.
- Kafka.
- Flink.
- Data validation.
- Dead Letter Queue.
- MinIO.
- Iceberg.
- Parquet.
- Spark.
- Airflow.
- PostgreSQL.
- Basic backend.
- Functional monitoring interface.
- Docker Compose.
- End-to-end tests.
- Learning documentation.

### P1: Implement after P0 is stable

- Historical disaster replay.
- Trino.
- dbt.
- Prometheus.
- Grafana.
- Schema Registry.
- Advanced reliability testing.

### P2: Advanced extensions

- Debezium.
- OpenLineage and Marquez.
- Satellite processing.
- Multi-broker Kafka experiments.
- Advanced geospatial analytics.
- Cloud deployment preparation.

All features remain part of the target architecture.

However, do not sacrifice a functioning P0 pipeline to produce incomplete P1 and P2 integrations.

Explicitly document deferred features and technical blockers.

---

## 33. Implementation tracking

Maintain `IMPLEMENTATION_STATUS.md` continuously.

Track:

```text
Component:
Implementation status:
Files created:
Dependencies:
Commands executed:
Tests executed:
Test results:
Known limitations:
Remaining work:
Next task:
```

Use the following statuses:

```text
NOT STARTED
IN PROGRESS
IMPLEMENTED
TESTED
VERIFIED
BLOCKED
DEFERRED
```

Implemented is not the same as tested.

Tested is not the same as fully verified end-to-end.

Also maintain:

- `LEARNING_ROADMAP.md`
- `DAILY_PROGRESS.md`
- `KNOWN_ISSUES.md`
- `COMPATIBILITY_MATRIX.md`
- `DATA_SOURCE_CATALOG.md`
- `BENCHMARK_RESULTS.md`

Make these documents persistent project records so development can continue across multiple Codex sessions without requiring the entire original specification again.

---

## 34. Final README requirements

Create a comprehensive professional GitHub README containing:

- Project name and description.
- Problem statement.
- Project objectives.
- Architecture diagram.
- Technology stack.
- Real-world datasets.
- Engineering features.
- Screenshots from the actual application.
- Setup instructions.
- PowerShell commands.
- Docker Compose profiles.
- Data pipeline walkthrough.
- Schema documentation.
- Testing instructions.
- Benchmark results.
- Security considerations.
- Known limitations.
- Future enhancements.
- Learning documentation links.
- Data-source attribution.

Do not fabricate achievements, performance statistics, screenshots or successful deployment claims.

Do not describe the platform as officially approved or validated for disaster response.

---

## 35. Final acceptance criteria

HydraFlow should be considered complete at the core implementation level only when:

1. Real environmental data has been retrieved from verified external sources.
2. Actual events are successfully published to Kafka.
3. Flink processes and validates those events.
4. Malformed records are successfully quarantined.
5. Data is stored persistently.
6. Iceberg tables can be queried.
7. Spark batch jobs produce verified analytical outputs.
8. Airflow executes at least one complete orchestrated workflow.
9. PostgreSQL contains meaningful analytical or operational data.
10. The backend returns actual stored data.
11. The frontend displays actual pipeline data.
12. An end-to-end smoke test passes.
13. Failure and recovery behaviour has been tested.
14. The project can be restarted using documented commands.
15. Learning documentation corresponds to the implemented source code.

Advanced features should be individually classified as verified, blocked or deferred.

Do not confuse a production-oriented portfolio platform with infrastructure that has undergone professional production security, operational and disaster-response certification.

---

## 36. Critical working instructions

Throughout development:

- Do not use fake API integrations.
- Do not fabricate datasets.
- Do not populate dashboards with random values presented as real.
- Do not create non-functional buttons.
- Do not silently swallow errors.
- Do not claim exactly-once delivery without verifying the complete data path.
- Do not add unnecessary technologies simply to increase the tech stack.
- Do not generate empty placeholder implementations and mark them complete.
- Do not use hardcoded production credentials.
- Do not delete existing unrelated files or Docker resources.
- Do not repeatedly rewrite functioning modules without a justified reason.
- Do not sacrifice code readability for unnecessary complexity.
- Do not build everything as one monolithic service.
- Do not spend the majority of development time on frontend aesthetics.
- Do not install unsupported or incompatible dependencies.
- Do not require unnecessary confirmation for ordinary project-scoped development decisions.

When encountering a blocker, investigate the logs, consult official documentation, attempt a reasonable resolution and record the outcome.

If external permissions or credentials are essential, clearly identify the blocker and continue developing independent components.

At every milestone, update the implementation status, execute appropriate tests and explain the next steps.

The final result must be a genuine, functional Data Engineering platform with understandable source code and reproducible infrastructure.

Start now by inspecting the current workspace, verifying the environment, checking compatibility and initializing Phase 0.

After Phase 0, proceed directly into Phase 1 implementation rather than stopping at an architectural proposal.

Build HydraFlow as a serious flagship Data Engineering project.