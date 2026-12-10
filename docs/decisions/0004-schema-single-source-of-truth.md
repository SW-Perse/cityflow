# ADR-0004: Pydantic model as schema source

Status: Accepted (2026-11-19)

## Context

The event contract has an executable Pydantic model and a JSON Schema used by
other tools. Keeping both definitions aligned is necessary for the contract to
mean the same thing in code and outside the Python process.

## Options considered

- **Pydantic model as source of truth** — Pro: validation and generated schema
  start from one executable definition. Con: JSON Schema cannot express every
  cross-field rule.
- **Maintain JSON Schema separately** — Pro: the external schema can describe
  its own format. Con: the model and schema can diverge.

## Decision

The Pydantic model is the source of truth. `contracts/export_schema.py`
generates the committed `contracts/parking_event.schema.json`. A CI 
schema-drift job is planned but not yet in plan §10. When added, it fails 
if regenerating the schema changes the committed file

## Consequences

Benefits:

- The committed schema is reproducible from the model.
- CI can detect schema drift.

Costs and known limits:

- JSON Schema cannot express the cross-field sign rules or the
  `event_id`/`sensor_id` match. Those rules remain in validators and
  `CONTRACT.md`.

## Related

- Plan §5.1
- `contracts/events.py`
- `contracts/export_schema.py`
- `contracts/parking_event.schema.json`
- `contracts/CONTRACT.md`

