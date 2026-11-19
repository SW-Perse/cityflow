"""Safe parsing and contract classification for parking-event payloads."""

import json
import re
from datetime import datetime

from pydantic import ValidationError

from .dlq import ContractViolation, DLQReason
from .events import EventType, ParkingEvent


def _violation(reason: DLQReason, detail: str) -> ContractViolation:
    return ContractViolation(reason, detail)


def _validate_timestamp(value: object) -> datetime:
    if not isinstance(value, str):
        raise _violation(DLQReason.INVALID_SCHEMA, "event_time must be a string")

    try:
        parsed = datetime.fromisoformat(
            value[:-1] + "+00:00" if value.endswith(("Z", "z")) else value
        )
    except (TypeError, ValueError) as exc:
        raise _violation(DLQReason.INVALID_TIMESTAMP, f"Invalid event_time: {exc}") from exc

    if parsed.tzinfo is None or parsed.utcoffset() is None:
        raise _violation(DLQReason.INVALID_TIMESTAMP, "event_time must be timezone-aware")
    return parsed


def parse_event(raw: bytes) -> ParkingEvent:
    """Parse bytes into ParkingEvent without leaking Pydantic validation errors."""
    if not isinstance(raw, (bytes, bytearray)):
        raise _violation(DLQReason.MALFORMED_JSON, "Payload must be bytes")

    try:
        payload = json.loads(raw)
    except (json.JSONDecodeError, UnicodeDecodeError) as exc:
        raise _violation(DLQReason.MALFORMED_JSON, f"Malformed JSON: {exc}") from exc

    if not isinstance(payload, dict):
        raise _violation(DLQReason.INVALID_SCHEMA, "Top-level JSON value must be an object")

    if "schema_version" not in payload:
        raise _violation(DLQReason.INVALID_SCHEMA, "Missing required field: schema_version")
    schema_version = payload["schema_version"]
    if type(schema_version) is not int:
        raise _violation(DLQReason.INVALID_SCHEMA, "schema_version must be an integer")
    if schema_version != 1:
        raise _violation(
            DLQReason.UNSUPPORTED_SCHEMA_VERSION, f"Unsupported schema_version: {schema_version}"
        )

    if "event_type" not in payload:
        raise _violation(DLQReason.INVALID_SCHEMA, "Missing required field: event_type")
    event_type_value = payload["event_type"]
    if not isinstance(event_type_value, str):
        raise _violation(DLQReason.INVALID_SCHEMA, "event_type must be a string")
    try:
        event_type = EventType(event_type_value)
    except ValueError as exc:
        raise _violation(
            DLQReason.UNKNOWN_EVENT_TYPE, f"Unknown event_type: {event_type_value}"
        ) from exc

    if "event_time" not in payload:
        raise _violation(DLQReason.INVALID_SCHEMA, "Missing required field: event_time")
    _validate_timestamp(payload["event_time"])

    if event_type in (EventType.ENTRY, EventType.EXIT):
        if "vehicle_delta" not in payload:
            raise _violation(DLQReason.INVALID_SCHEMA, "Missing required field: vehicle_delta")
        delta = payload["vehicle_delta"]
        if type(delta) is not int:
            raise _violation(DLQReason.INVALID_SCHEMA, "vehicle_delta must be an integer")
        if event_type == EventType.ENTRY and delta <= 0:
            raise _violation(DLQReason.DELTA_SIGN_MISMATCH, "ENTRY requires vehicle_delta > 0")
        if event_type == EventType.EXIT and delta >= 0:
            raise _violation(DLQReason.DELTA_SIGN_MISMATCH, "EXIT requires vehicle_delta < 0")

    if event_type == EventType.SNAPSHOT:
        if "reported_occupancy" not in payload:
            raise _violation(DLQReason.INVALID_SCHEMA, "Missing required field: reported_occupancy")
        occupancy = payload["reported_occupancy"]
        if occupancy is not None and type(occupancy) is not int:
            raise _violation(
                DLQReason.INVALID_SCHEMA, "reported_occupancy must be an integer or null"
            )

    if event_type == EventType.SENSOR_STATUS:
        if "sensor_status" not in payload:
            raise _violation(DLQReason.INVALID_SCHEMA, "Missing required field: sensor_status")

    try:
        return ParkingEvent.model_validate(payload)
    except ValidationError as exc:
        raise _violation(DLQReason.INVALID_SCHEMA, str(exc)) from exc


def build_event_id(sensor_id: str, sequence: int) -> str:
    """Build the deterministic event id for a sensor sequence number."""
    if not isinstance(sensor_id, str) or not re.fullmatch(r"[A-Z0-9_]+", sensor_id):
        raise ValueError("sensor_id must contain only uppercase letters, digits, and underscores")
    if type(sequence) is not int or sequence < 0:
        raise ValueError("sequence must be a non-negative integer")
    return f"{sensor_id}:{sequence}"
