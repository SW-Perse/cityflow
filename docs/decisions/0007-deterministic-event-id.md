# ADR-0007: Deterministic event IDs

Status: Accepted (2026-11-19)

## Context

At-least-once Kafka delivery and sensor reconnections require a stable identifier to distinguish retries from new sensor events.

## Decision

The producer uses the sensor counter to build `<sensor_id>:<integer>`, where the integer is the canonical ASCII decimal sequence. The exact event ID pattern is `^<sensor_id>:(0|[1-9][0-9]*)$`, with `<sensor_id>` constrained separately to `^[A-Z0-9_]+$`. The complete event ID pattern is `^[A-Z0-9_]+:(0|[1-9][0-9]*)$`. There is no sign, padding, or leading zero except `0` itself.

## Alternatives considered

- **UUID per send:** Rejected because retries and replay would generate a different event ID, defeating deterministic deduplication.
- **Zero-padded sequence:** Rejected because forms with leading zeroes introduce multiple spellings for the same sequence and are not the canonical form.
- **Hash of payload:** Rejected because it is not stable when payload metadata or serialization changes and it does not preserve a sensor-local sequence for operational debugging.

## Trade-offs

The sensor-local sequence is simple to generate and deterministic across retries, but producers must preserve sequence state and cannot normalize alternate padded forms. The string key supports exact deduplication and diagnostic correlation at the cost of no numeric sorting semantics. A UUID or payload hash would avoid sequence-state coordination only at the cost of non-deterministic retries or unstable identity.

## Consequences

The processor and both storage systems can correlate exactly the same event. Producers must not accept leading zeroes or generate an alternate ID for a resend.
