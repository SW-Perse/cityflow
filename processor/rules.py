"""Pure state rules: what one contract-valid event does to one parking's live state.

No I/O here. The PostgreSQL store feeds in the locked state row and writes the result back.
Rules follow plan sections 6.1-6.4 and docs/data-quality-rules.md; thresholds are configuration.
"""

from dataclasses import dataclass, field, replace
from datetime import datetime
from enum import StrEnum
from typing import Any

from contracts.dlq import DLQReason
from contracts.events import EventType, ParkingEvent

OK = "OK"
SATURE = "SATURE"
INCERTAIN = "INCERTAIN"

AWAITING_FIRST_EVENT = "AWAITING_FIRST_EVENT"  # seeded by infra/postgres/init/02_seed_reference.sql
SENSOR_REPORTED_UNKNOWN = "SENSOR_REPORTED_UNKNOWN"


class LedgerOutcome(StrEnum):
    """What the processor decided the first time it saw an event (stored in processed_events)."""

    APPLIED = "APPLIED"
    ANOMALY = "ANOMALY"
    QUARANTINE = "QUARANTINE"


# Reasons that event rules may clear on a consistent snapshot. Reasons added later by the
# watchdog (for example a silent sensor) are deliberately absent, so snapshots never clear them.
RECOVERABLE_REASONS = frozenset(
    {
        AWAITING_FIRST_EVENT,
        SENSOR_REPORTED_UNKNOWN,
        DLQReason.IMPOSSIBLE_COUNT.value,
        DLQReason.SUDDEN_DROP.value,
        DLQReason.DELTA_SNAPSHOT_MISMATCH.value,
        DLQReason.SNAPSHOT_CONTRADICTION.value,
    }
)
QUALITY_ALERT_TYPES = (
    DLQReason.IMPOSSIBLE_COUNT.value,
    DLQReason.SUDDEN_DROP.value,
    DLQReason.DELTA_SNAPSHOT_MISMATCH.value,
    DLQReason.SNAPSHOT_CONTRADICTION.value,
)
ALERT_SEVERITY = {DLQReason.IMPOSSIBLE_COUNT.value: "CRITICAL"}
DEFAULT_SEVERITY = "WARNING"


@dataclass(frozen=True)
class Thresholds:
    """Starting values from plan section 6.3; all overridable through settings."""

    drift_min_vehicles: int = 20
    drift_pct: float = 0.05
    drop_pct: float = 0.30
    drop_window_s: int = 60
    contradiction_window_s: int = 30
    stale_after_s: int = 86_400

    def tolerance(self, capacity: int) -> float:
        return max(self.drift_min_vehicles, self.drift_pct * capacity)


@dataclass(frozen=True)
class ParkingState:
    """The locked parking_live_status row joined with its reference capacity."""

    parking_id: str
    capacity: int
    alert_threshold_pct: int
    computed_occupancy: int
    reported_occupancy: int | None
    reported_at: datetime | None
    delta_since_reported: int
    status: str
    status_reason: str | None

    @property
    def baseline_known(self) -> bool:
        """Counting needs a trusted starting value, which only an occupancy reading provides."""
        return self.reported_occupancy is not None


@dataclass(frozen=True)
class AlertSpec:
    type: str
    severity: str
    details: dict[str, Any] = field(default_factory=dict)


@dataclass(frozen=True)
class Decision:
    outcome: LedgerOutcome
    reason: str | None
    detail: str
    state: ParkingState
    history: bool
    alert: AlertSpec | None = None
    close_alert_types: tuple[str, ...] = ()


def ledger_to_history(outcome: str, reason: str | None) -> bool:
    """Whether an event with this ledger outcome belongs in ClickHouse history.

    Quarantined events (impossible counts) never reach history; stale events are history only.
    """
    return outcome != LedgerOutcome.QUARANTINE or reason == DLQReason.STALE_EVENT


def _saturated(state: ParkingState) -> bool:
    return state.computed_occupancy * 100 >= state.alert_threshold_pct * state.capacity


def _settle(state: ParkingState, *, can_recover: bool) -> ParkingState:
    """Derive OK/SATURE, except that INCERTAIN is cleared only by a consistent snapshot."""
    if state.status == INCERTAIN and not (
        can_recover and state.status_reason in RECOVERABLE_REASONS
    ):
        return state
    return replace(state, status=SATURE if _saturated(state) else OK, status_reason=None)


def _applied(before: ParkingState, after: ParkingState) -> Decision:
    recovered = before.status == INCERTAIN and after.status != INCERTAIN
    return Decision(
        LedgerOutcome.APPLIED,
        None,
        "",
        after,
        history=True,
        close_alert_types=QUALITY_ALERT_TYPES if recovered else (),
    )


def _alert(event: ParkingEvent, reason: str, detail: str) -> AlertSpec:
    return AlertSpec(
        type=reason,
        severity=ALERT_SEVERITY.get(reason, DEFAULT_SEVERITY),
        details={
            "event_id": event.event_id,
            "sensor_id": event.sensor_id,
            "event_time": event.event_time.isoformat(),
            "detail": detail,
        },
    )


def _impossible(event: ParkingEvent, state: ParkingState) -> str | None:
    """Return why this event can never be valid for this parking, before touching any state."""
    capacity = state.capacity
    reported = event.reported_occupancy
    if reported is not None and not 0 <= reported <= capacity:
        return f"reported_occupancy {reported} is outside 0..{capacity}"
    delta = event.vehicle_delta
    if delta is not None and abs(delta) > capacity:
        return f"vehicle_delta {delta} exceeds capacity {capacity}"
    if event.event_type in (EventType.ENTRY, EventType.EXIT) and state.baseline_known:
        resulting = state.computed_occupancy + (delta or 0)
        if not 0 <= resulting <= capacity:
            return (
                f"{event.event_type.value} {delta} would make occupancy {resulting} "
                f"(computed {state.computed_occupancy}, capacity {capacity})"
            )
    return None


def _anomaly(
    event: ParkingEvent, state: ParkingState, reason: DLQReason, detail: str, reading: int
) -> Decision:
    # The reading is recorded, but computed occupancy is never auto-corrected (rule 6.4.3).
    after = replace(
        state,
        reported_occupancy=reading,
        reported_at=event.event_time,
        delta_since_reported=0,
        status=INCERTAIN,
        status_reason=reason.value,
    )
    return Decision(
        LedgerOutcome.ANOMALY,
        reason.value,
        detail,
        after,
        history=True,
        alert=_alert(event, reason.value, detail),
    )


def _evaluate_reading(event: ParkingEvent, state: ParkingState, thresholds: Thresholds) -> Decision:
    """Compare an occupancy reading with computed occupancy and with the previous reading."""
    reading = event.reported_occupancy
    at = event.event_time
    is_snapshot = event.event_type is EventType.SNAPSHOT

    if reading is None:
        # An explicit "unknown" from the sensor: valid, but never shown as a number.
        after = replace(
            state,
            reported_occupancy=None,
            reported_at=at,
            delta_since_reported=0,
            status=INCERTAIN,
            status_reason=SENSOR_REPORTED_UNKNOWN,
        )
        return _applied(state, after)

    if not state.baseline_known:
        after = replace(
            state,
            computed_occupancy=reading,
            reported_occupancy=reading,
            reported_at=at,
            delta_since_reported=0,
        )
        return _applied(state, _settle(after, can_recover=is_snapshot))

    capacity = state.capacity
    previous = state.reported_occupancy
    assert previous is not None and state.reported_at is not None
    seconds = (at - state.reported_at).total_seconds()
    net_delta = state.delta_since_reported
    drop = previous - reading

    if (
        drop > thresholds.drop_pct * capacity
        and seconds <= thresholds.drop_window_s
        and -net_delta < drop / 2
    ):
        detail = (
            f"reported occupancy fell from {previous} to {reading} in {seconds:.0f}s; "
            f"entries/exits explain {max(-net_delta, 0)} of the {drop} change"
        )
        return _anomaly(event, state, DLQReason.SUDDEN_DROP, detail, reading)

    tolerance = thresholds.tolerance(capacity)
    expected = previous + net_delta
    if (
        is_snapshot
        and seconds <= thresholds.contradiction_window_s
        and abs(reading - expected) > tolerance
    ):
        detail = (
            f"snapshot {reading} contradicts the reading {previous} from {seconds:.0f}s ago "
            f"(expected {expected} after deltas, tolerance {tolerance:.0f})"
        )
        return _anomaly(event, state, DLQReason.SNAPSHOT_CONTRADICTION, detail, reading)

    if abs(reading - state.computed_occupancy) > tolerance:
        detail = (
            f"reported {reading} vs computed {state.computed_occupancy} (tolerance {tolerance:.0f})"
        )
        return _anomaly(event, state, DLQReason.DELTA_SNAPSHOT_MISMATCH, detail, reading)

    after = replace(
        state,
        computed_occupancy=reading,
        reported_occupancy=reading,
        reported_at=at,
        delta_since_reported=0,
    )
    return _applied(state, _settle(after, can_recover=is_snapshot))


def decide(
    event: ParkingEvent, state: ParkingState, ingested_at: datetime, thresholds: Thresholds
) -> Decision:
    """Decide the outcome and the new parking state for one event, in Kafka order."""
    problem = _impossible(event, state)
    if problem is not None:
        reason = DLQReason.IMPOSSIBLE_COUNT
        after = replace(state, status=INCERTAIN, status_reason=reason.value)
        return Decision(
            LedgerOutcome.QUARANTINE,
            reason.value,
            problem,
            after,
            history=False,
            alert=_alert(event, reason.value, problem),
        )

    age = (ingested_at - event.event_time).total_seconds()
    if age > thresholds.stale_after_s:
        return Decision(
            LedgerOutcome.QUARANTINE,
            DLQReason.STALE_EVENT.value,
            f"event is {age:.0f}s old; accepted lateness is {thresholds.stale_after_s}s",
            state,
            history=True,
        )

    if event.event_type is EventType.SENSOR_STATUS:
        return _applied(state, state)

    after = state
    if event.event_type in (EventType.ENTRY, EventType.EXIT) and state.baseline_known:
        delta = event.vehicle_delta or 0
        after = replace(
            state,
            computed_occupancy=state.computed_occupancy + delta,
            delta_since_reported=state.delta_since_reported + delta,
        )

    has_reading = event.event_type is EventType.SNAPSHOT or event.reported_occupancy is not None
    in_order = state.reported_at is None or event.event_time >= state.reported_at
    if has_reading and in_order:
        return _evaluate_reading(event, after, thresholds)
    return _applied(state, _settle(after, can_recover=False))
