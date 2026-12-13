# Independent installation rehearsal

Run from a committed checkout in Windows PowerShell with Docker Desktop in Linux mode, Java 17 JDK, Git, curl, npm, Node and Microsoft Edge. Allow network access to Maven Central, npm, the image registries, Open-Meteo, USGS and NWDP. Check memory and disk before launching. The trial downloads SDKs and retains an independent broker, database, warehouse and checkpoint directory.

1. When using the same laptop budget, finish any active batch and run `.\scripts\stop.ps1` in the original checkout first. Keep both savepoint files. The rehearsal never stops the original installation for you.
2. Run `powershell -NoProfile -ExecutionPolicy Bypass -File scripts/rehearse.ps1 -BasePort 28500`. The next four ports must also be free. Use a shell without inherited HydraFlow credentials or Compose overrides.
3. The script clones the committed revision under .runtime and gives it a new project ID. Check the printed project name. It validates the configuration before starting, runs demo.ps1 and waits for an actual scheduled Airflow success. It compares SQL event identities over a graceful stop and resume. It checks the source trace and browser twice. A successful run stops the independent project and retains its volumes.
4. For optional SQL checks, enter the printed clone in a separate shell. Set HYDRA_PROJECT and COMPOSE_PROJECT_NAME to the exact printed test project name. Use `.\scripts\verify-analytics.ps1`, then stop that project using `.\scripts\stop.ps1`. Start other optional profiles separately with their own runbooks. A fresh demo has no NWS alerts, so sample validation for that contract needs a prior NWS alert ingest.
5. On failure, inspect the service logs and the last receipt in that clone. Keep the exact project name when diagnosing it. A failed run may retain running services for inspection. Use its own stop script when done. Never reuse the primary volume names. Return to the original checkout in a clean shell, run `.\scripts\resume.ps1` and then optionally `.\scripts\start-monitoring.ps1`.

## Observed run

VERIFIED scripts/rehearse.ps1 at f5431f2 on Windows with Docker 29.10.1, Compose 5.8.1, 12 CPUs and 8,173,273,088 bytes of Docker memory. Host free space before the pause was 25,099,845,632 bytes. The local Git clone used hydraflow-fresh58f56324, separate generated credentials, a project network, independent volumes and ports 28500 through 28504. Docker images and the host package caches were available. The script bootstrapped Maven, checked Spark dependencies and ran npm ci. Nine Java tests passed.

The six public products acknowledged 307 records. The simulator acknowledged 25. The archived envelopes arrived in groups of 500 and 180 across 20 and seven objects respectively. Spark published 307 real and 20 synthetic revisions. Airflow run scheduled__2026-12-13T07:00:00+00:00 succeeded from 08:05:18.818028 to 08:05:35.398356 UTC. Receipt 82148026-9d3b-58c8-a7d0-a2baeb8d4c40 referenced Silver 49872829224581532 and Gold 1925636799980011444.

The validation job resumed from savepoint-e4bd30-f8e21c53943d. Count, distinct count and MD5 of the ordered event IDs agreed before and after restart at 327 / 327 / 2dcb304a99d340c8f5efb5a957af5391. The USGS test traced c6c990a2ddf3a086edef2a0b8aa238046ed1b9aa762db02d07841daa2b158901 at partition 2 offset 0 both times. Two Edge tests passed before the restart in 15.0 s and again in 14.8 s with optional services absent. Local evidence is in .runtime/rehearsal-output.log.

## Independent warehouse queries on 13 December 2026

On the stopped fresh checkout, scripts/verify-analytics.ps1 started its PostgreSQL, MinIO and Trino dependencies independently. Receipt 82148026-9d3b-58c8-a7d0-a2baeb8d4c40 matched 327 Silver revisions, 307 distinct real samples in Gold and 327 serving rows. dbt returned 13 of 13, then 10 of 10 on the selected incremental build, with zero errors or skips. The source freshness test and documentation generation passed. The nine queries returned the following row counts.

| Quality | Gauge trends | History | Hourly | Regional rain | Freshness | Stations | Threshold joins | Window |
|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 7 | 9 | 144 | 307 | 3 | 7 | 18 | 3 | 48 |

Threshold joins are query results and confer no hazard classification. The local dbt client warned about certificate validation defaults. Keep this private HTTP lab isolated. Configure and validate TLS before shared operation. The three test services stopped after verification.
