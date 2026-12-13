# Working on HydraFlow

Read docs/MASTER_SPEC.md and IMPLEMENTATION_STATUS.md before changing a pipeline. Implement the next dependency-ready milestone and record the exact verification evidence. The deadline is 18 December 2026. Prioritize the P0 path in section 32.

Use only HydraFlow project resources. Never prune Docker, reset consumer offsets during startup, or change the experimental broker. Keep administrative listeners on loopback. Preserve upstream payloads and revisions. Record source origin, units, station or sampling-point identity, and UTC times. Label every simulated input. Keep replay isolated. Never invent source coverage, successful checks, screenshots, benchmarks or emergency thresholds.

## Acceptance checks

Review FINAL_ENGINEERING_REPORT.md and the matching runbook before extending an optional profile. Use scripts/smoke-test.ps1 -Browser against the active project. Use scripts/rehearse.ps1 from a committed checkout for a new installation. Preserve .env, broker state, source bytes and savepoints in the correct project. Keep test results separate from the primary counts. For a load test, use reliability-lab/run-load.ps1 -EnableTest and compare identities through publication before exporting a summary. Keep raw ledgers and credentials out of Git. Record failures and measured outcomes in the status and daily records.
