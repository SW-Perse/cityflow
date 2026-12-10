"""Builders shared by the processor unit tests."""

from datetime import UTC, datetime, timedelta

import psycopg

from contracts.events import EventType, ParkingEvent, SensorStatus
from processor.rules import ParkingState, Thresholds

T0 = datetime(2026, 12, 10, 12, 0, tzinfo=UTC)
NOW = T0 + timedelta(minutes=1)
THRESHOLDS = Thresholds()


def make_state(**overrides: object) -> ParkingState:
    values: dict[str, object] = {
        "parking_id": "PERRACHE_01",
        "capacity": 1000,
        "alert_threshold_pct": 95,
        "computed_occupancy": 500,
        "reported_occupancy": 500,
        "reported_at": T0,
        "delta_since_reported": 0,
        "status": "OK",
        "status_reason": None,
    }
    values.update(overrides)
    return ParkingState(**values)  # type: ignore[arg-type]


def awaiting_state() -> ParkingState:
    """The row seeded by 02_seed_reference.sql before any event."""
    return make_state(
        computed_occupancy=0,
        reported_occupancy=None,
        reported_at=None,
        status="INCERTAIN",
        status_reason="AWAITING_FIRST_EVENT",
    )


def make_event(
    event_type: EventType,
    *,
    seq: int = 1,
    at: datetime = T0,
    delta: int | None = None,
    reported: int | None = None,
    sensor_status: SensorStatus | None = None,
    sensor: str = "GATE_A_01",
    parking: str = "PERRACHE_01",
) -> ParkingEvent:
    fields: dict[str, object] = {
        "schema_version": 1,
        "event_id": f"{sensor}:{seq}",
        "event_time": at,
        "parking_id": parking,
        "sensor_id": sensor,
        "event_type": event_type,
    }
    if delta is not None:
        fields["vehicle_delta"] = delta
    if event_type is EventType.SNAPSHOT or reported is not None:
        fields["reported_occupancy"] = reported
    if sensor_status is not None:
        fields["sensor_status"] = sensor_status
    return ParkingEvent(**fields)  # type: ignore[arg-type]


def snapshot(value: int | None, *, seq: int = 1, at: datetime = T0) -> ParkingEvent:
    return make_event(EventType.SNAPSHOT, seq=seq, at=at, reported=value)


def query(dsn: str, sql: str, params: tuple = ()) -> list[tuple]:
    """Run one statement on a fresh connection and return all rows (integration tests)."""
    with psycopg.connect(dsn, autocommit=True) as conn:
        return conn.execute(sql, params).fetchall()


def entry(delta: int = 1, *, seq: int = 1, at: datetime = T0, reported: int | None = None):
    return make_event(EventType.ENTRY, seq=seq, at=at, delta=delta, reported=reported)


def exit_(delta: int = -1, *, seq: int = 1, at: datetime = T0, reported: int | None = None):
    return make_event(EventType.EXIT, seq=seq, at=at, delta=delta, reported=reported)
