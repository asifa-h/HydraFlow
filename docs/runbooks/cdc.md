# Configuration change capture

HydraFlow uses the existing serving.station_threshold relation and adds serving.station_config and serving.source_config for operational metadata. Measurements retain the station metadata supplied by their source. Changing configuration affects subsequent lookups. It never overwrites historical observations. The existing indicators query evaluates the latest available record against the current threshold on request. It does not reconstruct historical policy. For audited as-of analysis, first define effective times and replay policy.

## Run the isolated acceptance test

```powershell
docker compose --profile '*' build api
.\scripts\check-cdc.ps1 -EnableTest
```

The test uses hydraflow-cdctest, a random loopback Kafka port, generated secrets in .runtime/cdctest.env, and its own PostgreSQL and Kafka volumes. No Connect REST port is published. The first test seeds a synthetic source before initial snapshot. Later runs receive an insert because the original replication slot and offsets persist. A test-only unitless fixture checks the 60 to 90 second age setting. It provides no hazard calibration. The script removes only its generated source, station and threshold rows. History and deleted-state markers remain. The default stops the test stack.

## Enable for a development checkout

1. Plan a maintenance window, stop scheduled work and use scripts/stop.ps1 to save Flink state. Preserve database and broker volumes and local secrets.
2. Set HYDRA_WAL_LEVEL=logical in .env. Run scripts/init-local.ps1 and scripts/resume.ps1. Check PostgreSQL with `SHOW wal_level`. The Compose command caps retained slot WAL at 256 MB. This is a checkpoint-time limit. Monitor disk separately.
3. Run `docker compose --profile '*' up -d --wait connect` and `docker compose --profile '*' up -d metadata`. Inspect /api/v1/cdc after refreshing the API image. The reader checks both connector and task status, the consumer heartbeat and the logical slot. Only configuration metadata goes through CDC.
4. To pause, stop metadata then connect. A stopped connector can leave its slot retaining WAL. Resume with the same names, volume and offsets before retention runs out. Do not revert wal_level, drop a slot or reset offsets as part of startup. If the slot is lost, preserve history, compare the source tables with the projection and plan a new snapshot with independently named state.

## Follow a change

PostgreSQL writes changes to the write-ahead log. The dedicated replication account reads the pgoutput logical stream for publication hydra_config through slot hydra_config_v1. REPLICA IDENTITY FULL includes prior values on updates and deletes. The capture user has SELECT on the three published tables. The projection writer owns only the downstream cdc schema. No downstream relation belongs to the publication.

Kafka Connect stores offsets and worker state in hydro.connect.*. Its environment provider resolves the database password inside the worker. Three anchored RegexRouter transforms replace hydro.serving.station_config, hydro.serving.station_threshold and hydro.serving.source_config with hydro.cdc.stations, hydro.cdc.thresholds and hydro.cdc.sources. Each topic has three partitions. The primary key determines ordering within a partition.

The consumer stores every Kafka coordinate once and commits only after the database transaction. History includes prior and current JSON, source timestamp, apply timestamp, operation, log sequence number and key. Snapshot reads use r, creates c, updates u and deletes d. A subsequent null-value tombstone supports Kafka compaction. The current-state row retains its deletion marker and log position so a stale retry cannot resurrect it. An unknown operation or unexpected table fails processing. Additive JSON fields survive. Changing keys or removing required fields requires versioning and a new consumer test. The JSON measurement registry does not govern Debezium envelopes.

## Evidence on 12 December 2026

The first private run used Debezium 3.5.2.Final, Kafka Connect 4.2.0, Kafka 4.4.0 and PostgreSQL 16. The monitor returned operational with 12 history rows, an active slot in reserved state and 16,184 retained bytes at inspection. The test then stopped the cluster. The normal research checkout was left without a replication slot.

| Transition | Partition / offset | Source timestamp to projection |
|---|---|---:|
| Source snapshot | 1 / 0 | 3094.33 ms |
| Station create | 2 / 0 | 745.81 ms |
| Station rename | 2 / 1 | 343.07 ms |
| Threshold create | 0 / 0 | 726.41 ms |
| Threshold freshness update | 0 / 1 | 320.54 ms |
| Source deactivation after Connect restart | 1 / 1 | 725.44 ms |
| Threshold, station and source deletes | 0 / 2, 2 / 2, 1 / 2 | 324.64, 720.79, 316.57 ms |

All three tombstones arrived at offset 3 on their respective partitions. They have no source timestamp. The repeated station update was ignored, before and after labels were verified and only one current representation existed. These are individual observations.

See the [PostgreSQL logical replication configuration](https://www.postgresql.org/docs/16/logical-replication-config.html) and [Debezium PostgreSQL connector](https://debezium.io/documentation/reference/stable/connectors/postgresql.html).
