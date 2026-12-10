# ADR-0001: Canonical sensor event IDs

Status: Accepted (2026-11-19)

## Context

An event ID identifies a sensor event and is used for deduplication (recognising
a resend of an event). The sensor supplies the sequence from its own counter.
Deduplication compares IDs as strings, so one sensor event must have exactly one
spelling.

## Options considered

- **Random UUID per send** — Pro: a sender can create an ID without keeping a
  counter. Con: a resend gets a new ID, so deduplication fails.
- **Hash of the payload** — Pro: identical payloads produce the same ID. Con:
  two identical legitimate events can have the same payload and collide.
  Payload serialization can also change the hash when metadata or representation
  changes.
- **Fixed-width `\d{6}`** — Pro: IDs have a uniform width. Con: at roughly
  6,000 events/day/sensor, 999,999 divided by about 6,000 is about 166.7 days,
  so overflow occurs after roughly 5.5 months and every later message from that
  sensor is rejected.
- **Normalise by stripping zeroes** — Pro: multiple numeric spellings can be
  reduced to one. Con: the stored ID differs from the sensor's ID, so searches
  and DLQ-to-history joins fail; every comparison must normalise.
- **Canonical form** — Pro: the sensor ID is preserved and deduplication has
  one stable string to compare. Con: producers must use the stricter spelling
  and text sort is not numeric order.

## Decision

Use `event_id = <sensor_id>:<sequence>`, where the sequence comes from the
sensor's own counter and matches `^[A-Z0-9_]+:(0|[1-9][0-9]*)$`. The canonical
form has no leading zeroes, except for sequence `0`. Producers must not generate
padded forms.
A rebooted sensor reusing old IDs is silently IGNORED as DUPLICATE_EVENT. Mitigations 
are the snapshot drift check and monitoring events_duplicate_total per sensor.

## Consequences

Benefits:

- Resends preserve the same ID for deduplication.
- Searches and DLQ-to-history joins use the sensor's ID directly.

Costs and known limits:

- Producers are subject to a stricter format.
- Text sorting does not equal numeric sequence order.
- If a sensor restarts its counter, its new IDs collide with old IDs. The
  simulator never resets its counter.
- This narrows plan §5.1, which previously said `\d+`.
- Not decided yet: epoch in the id (needs contract v2)

## Related

- Plan §5.1
- `contracts/events.py`
- `contracts/parsing.py`
- `contracts/CONTRACT.md`