# Local operation

Run commands from the repository root in PowerShell. A first build needs Java 17, Node with npm, Docker Desktop in Linux mode, a network connection and sufficient disk for container layers, dependency caches and data. Use the core profile to run only the broker. Run .\scripts\demo.ps1 for the full verified research path. Edge is used for the Windows browser check. HYDRA_BROWSER can select a Playwright-supported browser channel.

## Startup and shutdown

1. Run .\scripts\init-local.ps1 once. The generated .env contains random project-specific passwords. Preserve it with the data volumes. Changing a password in the file after initial database creation requires a corresponding role change.
2. Run .\scripts\setup.ps1 and the packaged Maven build shown in README.md.
3. Start the broker with .\scripts\start.ps1. Use .\scripts\start-stream.ps1 for Flink and .\scripts\ingest.ps1 for one public source.
4. Run .\scripts\stop.ps1 for an orderly stop. It requests a Flink savepoint before stopping HydraFlow containers. Run .\scripts\resume.ps1 to reuse the same broker, object store, database, Airflow metadata and saved stream state.

The live and replay startup scripts record each active job ID and its starting restore URI. After an unclean JobManager shutdown they inspect only that job's checkpoint directory, select the highest numbered checkpoint containing `_metadata`, and fall back to its starting restore URI if needed. A clean stop replaces that record with the new savepoint URI. Older plain-text savepoint files remain readable. Use `-Restore` with the corresponding start script when recovering a job from before job-ID tracking was installed.

## Diagnose one boundary at a time

| Symptom | Check | Recovery |
|---|---|---|
| Engine pipe unavailable | docker info | Start Docker Desktop and wait for the Linux engine. |
| Listener collision | Get-NetTCPConnection -State Listen | Set HYDRA_KAFKA_PORT, HYDRA_FLINK_PORT or HYDRA_API_PORT in .env. Rerun setup for the corresponding service. |
| Missing live records | Inspect .runtime/manifests and raw bytes | Retry the failed source. The successful-request cursor advances after broker acknowledgements. |
| Missing or invalid units | Read hydro.dead-letter | Inspect original topic, partition, offset and reason. Correct the adapter before any deliberate replay. |
| Flink fails startup | Inspect job exceptions in the Flink UI and docker compose logs taskmanager | Rebuild the Maven job with the pinned Jackson BOM. For worker loss use the existing job's restart policy. |
| Spark HTTP 503 | docker compose --profile '*' logs batch | Check catalogue login, S3A jars, MinIO health and presence of validated archive objects. Reusing a completed batch UUID skips its work. |
| Empty dashboard | Check /api/v1/health/ready, /api/v1/batches and the last DAG run | Complete one materialization. A healthy database can be empty. |
| Missing upstream API data | Inspect HTTP status and last successful manifest | Respect source rate limits. Use a previously preserved response to study a failure. |

Inspect the current Airflow schedule with docker compose --profile '*' exec airflow airflow dags list-runs -d hydraflow_materialize -o json. A successful DAG writes a UUID and Silver/Gold snapshot IDs to serving.batch_run.

## Isolation and production boundary

Only the local developer controls the Compose network. Kafka and Flink use plaintext on that network. Host listeners bind to loopback. The API logs request IDs and reads PostgreSQL through a read-only role. The Spark HTTP service is internal and accepts a fixed job and a UUID. Production deployment requires TLS, broker ACLs, service identity, externally managed secrets, replicated brokers, catalog and object-store backups, and tested restore procedures. Kafka retention defaults to seven days. Copy source bytes, manifests, database backups and Flink snapshots together when moving the installation.
