"""Pure fault transformations and simulator-control command construction."""

import json
from collections import deque
from collections.abc import Iterable, Iterator
from datetime import timedelta
from enum import StrEnum

from contracts.events import EventType, ParkingEvent
from contracts.parsing import build_event_id


class FaultType(StrEnum):
    ENTRY = "ENTRY"
    IMPOSSIBLE_COUNT = "IMPOSSIBLE_COUNT"
    NEGATIVE_COUNT = "NEGATIVE_COUNT"
    OVER_CAPACITY = "OVER_CAPACITY"
    SUDDEN_DROP = "SUDDEN_DROP"
    DUPLICATE = "DUPLICATE"
    MALFORMED = "MALFORMED"
    INVALID_SCHEMA = "INVALID_SCHEMA"
    SENSOR_SILENCE = "SENSOR_SILENCE"


def _snapshot_payload(event: ParkingEvent, occupancy: int) -> dict[str, object]:
    payload = event.model_dump(mode="json")
    payload.update(
        event_type=EventType.SNAPSHOT.value,
        reported_occupancy=occupancy,
    )
    payload.pop("vehicle_delta", None)
    payload.pop("sensor_status", None)
    return payload


def craft_fault_payload(
    event: ParkingEvent,
    fault: FaultType,
    *,
    value: int | None = None,
    capacity: int | None = None,
) -> bytes:
    """Encode a faulted snapshot or deliberately invalid byte payload."""
    if fault == FaultType.ENTRY:
        return craft_fault_payloads(event, fault)[0]
    if fault == FaultType.SENSOR_SILENCE:
        raise ValueError("SENSOR_SILENCE is a simulator-control command, not an event")
    if fault == FaultType.DUPLICATE:
        # An ENTRY, not a snapshot: only counted events can show double counting.
        entry = ParkingEvent(
            schema_version=event.schema_version,
            event_id=event.event_id,
            event_time=event.event_time,
            parking_id=event.parking_id,
            sensor_id=event.sensor_id,
            event_type=EventType.ENTRY,
            vehicle_delta=1,
        )
        return entry.model_dump_json(exclude_none=True).encode("utf-8")
    if fault == FaultType.MALFORMED:
        return b'{"schema_version":'
    if fault == FaultType.INVALID_SCHEMA:
        payload = _snapshot_payload(event, event.reported_occupancy or 0)
        payload.pop("event_time")
        return json.dumps(payload, separators=(",", ":")).encode("utf-8")
    if fault == FaultType.IMPOSSIBLE_COUNT:
        if value is None:
            raise ValueError("IMPOSSIBLE_COUNT requires an explicit value")
        occupancy = value
    elif fault == FaultType.NEGATIVE_COUNT:
        occupancy = -1
    elif fault == FaultType.OVER_CAPACITY:
        if capacity is None:
            raise ValueError("OVER_CAPACITY requires the parking capacity")
        occupancy = capacity + 1
    elif fault == FaultType.SUDDEN_DROP:
        occupancy = 0
    else:
        raise ValueError(f"Unsupported fault type: {fault}")
    return json.dumps(_snapshot_payload(event, occupancy), separators=(",", ":")).encode("utf-8")


def craft_sudden_drop_payloads(event: ParkingEvent, capacity: int) -> list[bytes]:
    """Create a high snapshot followed one simulated second later by a zero snapshot."""
    if capacity < 1:
        raise ValueError("capacity must be greater than zero")
    sensor_id, sequence_text = event.event_id.rsplit(":", 1)
    sequence = int(sequence_text)
    high_occupancy = max(1, round(capacity * 0.9))
    high_event = ParkingEvent(
        schema_version=1,
        event_id=build_event_id(sensor_id, sequence + 1),
        event_time=event.event_time,
        parking_id=event.parking_id,
        sensor_id=event.sensor_id,
        event_type=EventType.SNAPSHOT,
        reported_occupancy=high_occupancy,
    )
    drop_event = ParkingEvent(
        schema_version=1,
        event_id=build_event_id(sensor_id, sequence + 2),
        event_time=event.event_time + timedelta(seconds=1),
        parking_id=event.parking_id,
        sensor_id=event.sensor_id,
        event_type=EventType.SNAPSHOT,
        reported_occupancy=0,
    )
    return [
        high_event.model_dump_json().encode("utf-8"),
        drop_event.model_dump_json().encode("utf-8"),
    ]


def craft_fault_payloads(
    event: ParkingEvent,
    fault: FaultType,
    *,
    value: int | None = None,
    capacity: int | None = None,
    count: int = 1,
) -> list[bytes]:
    """Create the event batch for one injected fault without performing I/O."""
    if count < 1:
        raise ValueError("count must be at least one")

    sensor_id, sequence_text = event.event_id.rsplit(":", 1)
    sequence = int(sequence_text)
    if fault == FaultType.ENTRY:
        entries = (
            ParkingEvent(
                schema_version=event.schema_version,
                event_id=build_event_id(sensor_id, sequence + offset),
                event_time=event.event_time + timedelta(milliseconds=offset),
                parking_id=event.parking_id,
                sensor_id=sensor_id,
                event_type=EventType.ENTRY,
                vehicle_delta=1,
            )
            for offset in range(count)
        )
        return [entry.model_dump_json(exclude_none=True).encode("utf-8") for entry in entries]
    if fault == FaultType.DUPLICATE:
        encoded = craft_fault_payload(event, fault, value=value, capacity=capacity)
        return [encoded] * count
    if fault == FaultType.SUDDEN_DROP:
        if capacity is None:
            raise ValueError("SUDDEN_DROP requires the parking capacity")
        return craft_sudden_drop_payloads(event, capacity)
    return [craft_fault_payload(event, fault, value=value, capacity=capacity)]


def transform_stream(
    events: Iterable[ParkingEvent],
    fault: FaultType,
    *,
    value: int | None = None,
    capacity: int | None = None,
    duplicate_count: int = 2,
) -> Iterator[bytes]:
    """Apply one fault to a finite stream; duplicate mode resends its final N events."""
    if fault == FaultType.SENSOR_SILENCE:
        raise ValueError("Use silence_command for SENSOR_SILENCE")
    if fault == FaultType.DUPLICATE:
        if duplicate_count < 1:
            raise ValueError("duplicate_count must be at least one")
        recent: deque[bytes] = deque(maxlen=duplicate_count)
        for event in events:
            encoded = event.model_dump_json().encode("utf-8")
            recent.append(encoded)
            yield encoded
        yield from recent
        return

    iterator = iter(events)
    if fault == FaultType.SUDDEN_DROP:
        if capacity is None:
            raise ValueError("SUDDEN_DROP requires the parking capacity")
        last: ParkingEvent | None = None
        for event in iterator:
            if last is not None:
                yield last.model_dump_json().encode("utf-8")
            last = event
        if last is None:
            return
        yield last.model_dump_json().encode("utf-8")
        yield from craft_sudden_drop_payloads(last, capacity)
        return

    first = next(iterator, None)
    if first is None:
        return
    if fault == FaultType.ENTRY:
        yield from craft_fault_payloads(first, fault, value=value, capacity=capacity)
    else:
        yield craft_fault_payload(first, fault, value=value, capacity=capacity)
    for event in iterator:
        yield event.model_dump_json().encode("utf-8")


def silence_command(sensor_id: str, duration_s: int) -> bytes:
    if not sensor_id:
        raise ValueError("sensor_id must not be empty")
    if duration_s <= 0:
        raise ValueError("duration_s must be greater than zero")
    return json.dumps(
        {"command": "silence", "sensor_id": sensor_id, "duration_s": duration_s},
        separators=(",", ":"),
    ).encode("utf-8")
