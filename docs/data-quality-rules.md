# Data-quality rules

This document records the policy in [project plan sections 6.1-6.4](CityFlow_project_plan.md#6-data-quality-and-trust-model). Thresholds below are starting values and must be configuration, not hard-coded constants. These are the processor and product rules; the event-driven ones are implemented in `processor/rules.py` (J4), the time-driven ones (silence watchdog, durable saturation) in J5, and the daily reconciliation in J6.

## Outcomes

| Outcome | Meaning | Example |
|---|---|---|
| **IGNORE** | Harmless; count it in a metric | Duplicate after reconnection |
| **REJECT** | Unusable; store it in the DLQ with its reason | Malformed JSON |
| **QUARANTINE** | Parsable but suspicious; store aside and do not apply to state | Occupancy above capacity |
| **ANOMALY** | Store in history and flag it; parking state becomes `INCERTAIN` | Sudden drop from 740 to 0 |

## DLQ reason codes

Origins: **B** = derived from the brief; **T** = team notes; **+** = analysis addition.

| Code | Trigger | Outcome | Origin |
|---|---|---|---|
| `DUPLICATE_EVENT` | `event_id` already processed | IGNORE | B, T |
| `IMPOSSIBLE_COUNT` | Occupancy is below zero or above capacity | QUARANTINE + critical alert | B, T |
| `INVALID_SCHEMA` | Required field missing or wrong type | REJECT | T |
| `DELTA_SNAPSHOT_MISMATCH` | Computed and reported occupancy diverge beyond tolerance | ANOMALY | B |
| `SNAPSHOT_CONTRADICTION` | Conflicting snapshots for the same moment | ANOMALY; apply the reconciliation rule below | B |
| `CONTEXT_MISSING_VALIDITY` | Weather/event row has no validity period | REJECT (Airflow load) | B |
| `MALFORMED_JSON` | Payload cannot be parsed | REJECT; retain raw bytes | + |
| `UNKNOWN_EVENT_TYPE` | Value is outside the event enum | REJECT | + |
| `UNSUPPORTED_SCHEMA_VERSION` | Unknown `schema_version` | REJECT | + |
| `UNKNOWN_PARKING` / `UNKNOWN_SENSOR` | ID is absent from the referential | REJECT | + |
| `SENSOR_PARKING_MISMATCH` | Sensor belongs to another parking | REJECT | + |
| `INVALID_TIMESTAMP` | `event_time` is unparsable, naive, or far in the future | REJECT | + |
| `STALE_EVENT` | Event is older than the accepted lateness window | QUARANTINE (history only) | + |
| `DELTA_SIGN_MISMATCH` | ENTRY has negative delta or EXIT has positive delta | REJECT | + |
| `SUDDEN_DROP` | Example: occupancy 740 → 0 in 30 seconds | ANOMALY; state becomes `INCERTAIN` | + |
| `PROCESSING_ERROR` | Unexpected exception (top-level catch-all) | REJECT with stack trace | + |

Silent sensors are **not** a DLQ case: they are detected from an absence of events by the watchdog and handled with an alert. Each DLQ row retains the raw payload, reason code, error detail, Kafka topic/partition/offset, `received_at`, and processor version.

## Parking freshness and status

Freshness is based on `ingested_at`, the receiving system's clock, not the sensor's `event_time`.

| Concept | Values | Starting rule |
|---|---|---|
| Freshness (per sensor and parking) | `FRESH` / `STALE` / `SILENT` | FRESH ≤ 2 minutes; STALE 2-15 minutes; SILENT > 15 minutes |
| Parking status | `OK` / `SATURE` / `INCERTAIN` | Rules below |

- Set `SATURE` when occupancy is at or above `alert_threshold_pct` (default 95%). Raise a durable saturation alert when it remains saturated for at least 10 minutes.
- Set `INCERTAIN` if an active sensor is SILENT for more than 15 minutes, a `SUDDEN_DROP` or `IMPOSSIBLE_COUNT` is detected, or computed/reported drift is above tolerance.
- Resolve `INCERTAIN` to `OK` only after fresh data and a consistent confirming snapshot, or an explicit operator/batch reconciliation.
- Never display an uncertain occupancy as zero. Show “unknown” with the last known value and its age.
- Detect a sudden drop when reported occupancy falls by more than 30% of capacity within 60 seconds and entry/exit deltas in that window explain less than half the change.
- Drift tolerance is `max(20 vehicles, 5% of capacity)`.

All thresholds are configurable; the values above are starting points, not permanent constants.

## Snapshot reconciliation

1. Store every snapshot in history; do not discard it.
2. If a snapshot is within tolerance of computed occupancy, align the computed value to it, reset accumulated counting error, and log the reconciliation.
3. If a snapshot is outside tolerance, raise `DELTA_SNAPSHOT_MISMATCH`, set status to `INCERTAIN`, and do **not** automatically correct the computed value. Display the computed value as estimated.
4. If two snapshots within 30 seconds contradict each other, raise `SNAPSHOT_CONTRADICTION` and keep status `INCERTAIN` until a later consistent snapshot.
5. Daily consolidation recomputes occupancy from raw events and reports residual drift.

## Implementation notes (J4)

Decisions the plan left open, as implemented in `processor/rules.py`:

- **Baseline.** Counting needs a trusted starting value. Until a parking has an occupancy reading, ENTRY/EXIT events are stored in history but not counted, and the status stays `INCERTAIN` (`AWAITING_FIRST_EVENT`). The first reading sets the baseline.
- **Readings.** A reading is a SNAPSHOT, or an ENTRY/EXIT carrying `reported_occupancy`. Both are compared with computed occupancy; only a SNAPSHOT can clear `INCERTAIN`, as the rule above requires a confirming snapshot.
- **Order of checks for a reading:** sudden drop, then snapshot contradiction (snapshots only), then delta/snapshot mismatch, otherwise consistent (computed is aligned). Sudden drop uses the net deltas since the previous reading (`delta_since_reported`).
- **Impossible values** (reported occupancy outside 0..capacity, one delta larger than capacity, or a delta that would push computed occupancy outside 0..capacity) are quarantined before touching state: computed occupancy is unchanged, the status becomes `INCERTAIN`, a critical alert opens, and the event never reaches ClickHouse history.
- **Unknown occupancy.** A snapshot with `reported_occupancy = null` is valid but flagged: `INCERTAIN` (`SENSOR_REPORTED_UNKNOWN`) and the baseline is dropped until the next valid reading.
- **Out-of-order readings** (older than the latest reading) are stored but not evaluated, so a late message cannot overwrite newer information. Impossible values are still caught.
- **Stale events** (older than `PROCESSOR_STALE_AFTER_S`, default 24 h) are quarantined as history only. Events more than `PROCESSOR_FUTURE_SKEW_S` (300 s) in the future, or before the year 2000, are rejected as `INVALID_TIMESTAMP`.
- **Alerts.** `IMPOSSIBLE_COUNT` is `CRITICAL`; `SUDDEN_DROP`, `DELTA_SNAPSHOT_MISMATCH` and `SNAPSHOT_CONTRADICTION` are `WARNING`. At most one open alert per parking and type. They close automatically when a consistent snapshot returns the parking to `OK`; the alert row and the history keep the evidence.
- **Reasons owned by event rules** can be cleared by a snapshot. Reasons added by the watchdog in J5 are not in that set, so a snapshot never clears a silent-sensor `INCERTAIN`.
