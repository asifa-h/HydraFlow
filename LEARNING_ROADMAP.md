# Learning order

1. Read docs/architecture/flows.md and trace ownership of one response and one event.
2. Start Kafka, describe a topic and compare partition offsets before and after a run.
3. Follow a Java adapter from HTTP response to canonical event and broker acknowledgement.
4. Inspect event-time validation, DLQ and recovery when Phase 2 is available.
5. Trace a Silver fact to its Bronze object before exploring analytical aggregates.

The full per-technology curriculum and assessment requirements are in docs/MASTER_SPEC.md section 29.
