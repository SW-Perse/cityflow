# Parking Event Contract v1

This document defines the frozen `parking-events` producer contract. The Pydantic model is the executable source of truth in `contracts/events.py`.

## Fields

| Field | Type | Required | Rule |
|---|---|---|---|
| `schema_version` | int | yes | Exactly `1`. |
| `event_id` | string | yes | `<sensor_id>:<sequence>`, matching `^[A-Z0-9_]+:(0\|[1-9][0-9]*)$`; deterministic across retries. |
| `event_time` | ISO-8601 datetime | yes | Must include timezone information; values are normalized to UTC. |
| `parking_id` | string | yes | Producer parking identifier. |
| `sensor_id` | string | yes | Uppercase alphanumeric/underscore identifier; must match the sensor part of `event_id`. |
| `event_type` | enum | yes | `ENTRY`, `EXIT`, `SNAPSHOT`, or `SENSOR_STATUS`. |
| `vehicle_delta` | int or null | ENTRY/EXIT | `ENTRY` requires a value greater than zero; `EXIT` requires a value less than zero. |
| `reported_occupancy` | int or null | SNAPSHOT | Required for snapshots. `null` explicitly means that the sensor reports unknown occupancy and is valid but flagged. |
| `sensor_status` | enum or null | SENSOR_STATUS | `OK`, `DEGRADED`, or `OFFLINE`. |

`ingested_at` is processor metadata and is not part of this producer contract.

### Event ID canonical form

An event ID has exactly one canonical spelling: the sensor ID, a colon, and a
non-negative ASCII decimal sequence with no leading zeroes, except for the
sequence `0` itself (for example, `GATE_A_02:0` or `GATE_A_02:123`). Deduplication
compares event IDs as strings, so accepting alternate spellings could represent
the same sensor event as different events. This is stricter for producers, and
text sorting of IDs does not represent numeric sequence order.

## Valid examples

```json
{"schema_version":1,"event_id":"GATE_A_02:123","event_time":"2026-11-19T17:42:10Z","parking_id":"PERRACHE_01","sensor_id":"GATE_A_02","event_type":"ENTRY","vehicle_delta":1,"reported_occupancy":731}
```

```json
{"schema_version":1,"event_id":"GATE_A_02:124","event_time":"2026-11-19T18:42:10+01:00","parking_id":"PERRACHE_01","sensor_id":"GATE_A_02","event_type":"SNAPSHOT","reported_occupancy":null}
```

```json
{"schema_version":1,"event_id":"GATE_A_02:125","event_time":"2026-11-19T17:43:10Z","parking_id":"PERRACHE_01","sensor_id":"GATE_A_02","event_type":"SENSOR_STATUS","sensor_status":"DEGRADED"}
```

## Invalid examples

```json
{"schema_version":1,"event_id":"GATE_A_02:1","event_time":"2026-11-19T17:42:10Z","parking_id":"PERRACHE_01","sensor_id":"GATE_A_02","event_type":"ENTRY","vehicle_delta":-1}
```

This is invalid because an `ENTRY` has a negative `vehicle_delta`.

```json
{"schema_version":1,"event_id":"OTHER_SENSOR:1","event_time":"2026-11-19T17:42:10Z","parking_id":"PERRACHE_01","sensor_id":"GATE_A_02","event_type":"EXIT","vehicle_delta":-1}
```

This is invalid because the event id sensor part does not equal `sensor_id`.

Naive timestamps such as `"2026-11-19T17:42:10"` are invalid; producers must include `Z` or an offset.

## Evolution policy

The v1 contract is frozen. Future evolution is allowed only through additive optional fields and a `schema_version` bump, in a pull request approved by the team. Required fields and existing field meanings must not change through an additive evolution.

## Schema export

Run `make contract-schema` or `uv run python -m contracts.export_schema` to refresh `contracts/parking_event.schema.json`.
