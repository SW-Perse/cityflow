# ADR-0002: Strict contract validation

Status: Accepted (2026-11-19)

## Context

The event contract must distinguish valid data from malformed producer
messages. Strict validation means values are checked without silently changing
their types.

## Options considered

- **Strict contract** — Pro: extra fields, coercible integers, naive timestamps,
  and missing values are distinguished explicitly. Con: more messages go to
  the DLQ (dead-letter queue, where rejected messages are retained).
- **Permissive contract** — Pro: more producer messages pass validation. Con:
  `"1"` and `true` could be accepted as integers, and a naive timestamp could
  be assumed to be UTC, hiding producer errors.
- **Treat missing and `null` occupancy alike** — Pro: fewer distinctions for
  consumers. Con: it loses the meaning that an explicit `null` reports unknown
  occupancy.

## Decision

- Forbid unknown fields with `extra="forbid"`.
- Use `StrictInt`, so `"1"` and `true` are not coerced to integers.
- Reject naive timestamps instead of assuming UTC.
- Allow `reported_occupancy: null` to mean “unknown”, while distinguishing it
  from a missing field.

## Consequences

Benefits:

- Producer mistakes are surfaced at the contract boundary.
- Unknown occupancy is not confused with a missing field.

Costs and known limits:

- More messages go to the DLQ.
- A v1 consumer rejects messages carrying new fields. Evolution therefore
  requires a `schema_version` bump, with consumers upgraded before producers.

## Related

- Plan §5.1
- `contracts/events.py`
- `contracts/parsing.py`
- `contracts/dlq.py`

