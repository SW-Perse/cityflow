# ADR-0003: Separate contract and state validation

Status: Accepted (2026-11-19)

## Context

Contract validation checks what one message shows by itself. Other checks need
data outside the message, such as PostgreSQL reference data or previously
processed events. A DLQ reason identifies why a message was rejected or
flagged.

## Options considered

- **Parse-only contract checks** — Pro: the parser remains independent of
  PostgreSQL and state. Con: capacity bounds, unknown references, and
  duplicates cannot be decided there.
- **Check reference and state during parsing** — Pro: all decisions happen in
  one step. Con: parsing would require PostgreSQL and prior state, mixing
  layers and preventing `parse_event` from being a one-message check.
- **Staged checks** — Pro: each stage uses only the information it needs and
  can assign the relevant stage. Con: some contract rules are repeated by
  the parser to produce specific reason codes.

## Decision

`parse_event` checks only one message and assigns the `contract` stage. Its
check order is: JSON, object, `schema_version`, `event_type`, `event_time`,
required fields, delta sign, then generic validation. Most-specific-first
ordering matters because it gives the most useful diagnosis, such as an
unknown event type or delta sign mismatch instead of only `INVALID_SCHEMA`.

Capacity bounds (`IMPOSSIBLE_COUNT`), unknown parking or sensor, and duplicates
need PostgreSQL or processing state, so later `reference` and `state` stages
handle them.

`parse_event` re-implements some rules by hand to produce specific reason
codes, rather than mapping `ValidationError.errors()`. One test per reason code
mitigates the risk of drift between `events.py` and `parsing.py`.

## Consequences

Benefits:

- Parsing stays independent of PostgreSQL and state.
- Diagnostics retain the most specific available reason.

Costs and known limits:

- Some rules exist in both `events.py` and `parsing.py`.
- Those descriptions can drift; reason-code tests are the mitigation.

## Related

- Plan §6.2
- `contracts/events.py`
- `contracts/parsing.py`
- `contracts/dlq.py`

