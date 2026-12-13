# Contract registry

Build the Java reactor first. The verification script checks the measurement schema inside the packaged Flink job. From the root of the Windows checkout, run the following.

```powershell
.\.tools\apache-maven-3.9.11\bin\mvn.cmd -o package
.\scripts\verify-registry.ps1
```

The optional `registry` profile runs Apicurio Registry 3.4.0 with the PostgreSQL database and login `hydra_registry`. The initialization service creates that database once, using a generated password from the checkout's ignored `.env`. The registry listens inside the project network. Only trusted local services should join this network. Stop it after verification with `docker compose --profile '*' stop registry`.

## What the check protects

The registry group `hydraflow` contains two JSON artifacts. The `environment` contract covers measurement events and the `upstream-document` contract covers agency documents. Both carry the event field `schema_version` with value `1.0.0`. The registry checker validates the Draft 2020-12 definitions, compares each fingerprint against [the version history](../../schemas/history.json), and verifies that the Flink JAR carries the same measurement contract.

A fresh registry receives both definitions. Subsequent checks read back each exact version and compare the parsed JSON to the local source. An existing conflicting definition or compatibility rule fails verification. The configured policy is BACKWARD_TRANSITIVE. Two version-creation dry runs relax the required event ID and then change its type to an integer. The first must succeed and the second must return a compatibility violation. The checker compares version counts before and after the probes.

When the Control Center contains measurements and official alerts, also run the following.

```powershell
.\scripts\verify-registry.ps1 -Samples
```

The sample check reads up to 500 published measurement payloads and 100 agency alerts, including expired alerts. It fails if either sample is empty. It performs structural JSON Schema validation. Flink applies additional field, unit, identity and timestamp checks to the measurements. The live stream reads its packaged definition and can continue if the registry goes offline. This integration checks releases and stored samples. Kafka messages retain their existing JSON format.

## Evolution and recovery

The fingerprint is SHA-256 of UTF-8 JSON serialized with sorted keys and compact separators by the Python verifier. Preserve existing fingerprints. A new contract requires an explicit schema version, compatibility probes against existing readers, a reviewed migration for new versions and matching reader support. Changing the version constant can reject old events. Keep the existing reader until saved data and stream recovery have been tested.

On 12 December 2026, the checker registered both contracts, accepted compatible changes and rejected incompatible ones. After a registry restart it found one version per artifact. The two checks against live data validated 349 measurement payloads and 12 agency documents. The registry API reported SQL storage. The local test exercised the same script added to CI. Remote CI execution is tracked separately.

## Reader and registry results on 13 December 2026

The Java producer sends JSON containing schema_version. Flink validates the packaged schema, not a wire-format registry ID. A CI check compares the packaged and registered JSON. For both contracts, the dry run accepted relaxing required event_id and rejected changing its type. Both optional top-level property proposals, one with default and one empty, were rejected under Apicurio's properties comparison on the open object. Local reader tests accepted new and unknown optional fields in both directions, detected missing event IDs, wrong types and invalid versions, and applied the default explicitly to a copy while retaining identity. A JSON Schema default does not populate a payload automatically. Keep new fields inside an existing compatible metadata contract or use a new versioned artifact with a dual-reader rollout. No registered schema was changed. Samples validated were 351 measurements and 12 alerts.
