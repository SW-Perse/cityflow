"""Tests for the frozen parking-event contract v1."""

import json
from datetime import UTC, datetime

import pytest
from pydantic import ValidationError

from contracts.dlq import REASON_META, ContractViolation, DLQReason, Outcome, Stage
from contracts.events import EventType, ParkingEvent, SensorStatus
from contracts.parsing import build_event_id, parse_event


def event_payload(event_type: str = "ENTRY", **overrides: object) -> dict[str, object]:
    payload: dict[str, object] = {
        "schema_version": 1,
        "event_id": "GATE_A_02:123",
        "event_time": "2026-11-19T17:42:10Z",
        "parking_id": "PERRACHE_01",
        "sensor_id": "GATE_A_02",
        "event_type": event_type,
    }
    if event_type == "ENTRY":
        payload["vehicle_delta"] = 1
    elif event_type == "EXIT":
        payload["vehicle_delta"] = -1
    elif event_type == "SNAPSHOT":
        payload["reported_occupancy"] = 731
    elif event_type == "SENSOR_STATUS":
        payload["sensor_status"] = "DEGRADED"
    payload.update(overrides)
    return payload


def raw(payload: object) -> bytes:
    return json.dumps(payload).encode("utf-8")


@pytest.mark.parametrize("event_type", ["ENTRY", "EXIT", "SNAPSHOT", "SENSOR_STATUS"])
def test_valid_events_of_each_type(event_type: str) -> None:
    event = parse_event(raw(event_payload(event_type)))
    assert event.event_type == EventType(event_type)
    assert event.event_time.tzinfo is not None


def test_snapshot_accepts_explicit_null_unknown_occupancy() -> None:
    event = parse_event(raw(event_payload("SNAPSHOT", reported_occupancy=None)))
    assert event.reported_occupancy is None


def test_snapshot_requires_reported_occupancy() -> None:
    payload = event_payload("SNAPSHOT")
    payload.pop("reported_occupancy")
    with pytest.raises(ContractViolation) as caught:
        parse_event(raw(payload))
    assert caught.value.reason == DLQReason.INVALID_SCHEMA


def test_direct_snapshot_requires_reported_occupancy() -> None:
    payload = event_payload("SNAPSHOT")
    payload.pop("reported_occupancy")
    with pytest.raises(ValidationError):
        ParkingEvent.model_validate(payload)


def test_exit_event_accepts_negative_delta() -> None:
    event = parse_event(raw(event_payload("EXIT")))
    assert event.vehicle_delta == -1


def test_deterministic_event_id() -> None:
    assert build_event_id("GATE_A_02", 123) == "GATE_A_02:123"
    assert build_event_id("GATE_A_02", 0) == "GATE_A_02:0"
    assert build_event_id("GATE_A_02", 123) == build_event_id("GATE_A_02", 123)


@pytest.mark.parametrize("sequence", ["000123", "0123", "000", "-1", "", "١٢٣"])
def test_non_canonical_event_id_is_rejected(sequence: str) -> None:
    with pytest.raises(ContractViolation) as caught:
        parse_event(raw(event_payload("ENTRY", event_id=f"GATE_A_02:{sequence}")))
    assert caught.value.reason == DLQReason.INVALID_SCHEMA


@pytest.mark.parametrize("sequence", ["0", "123", "1000000"])
def test_canonical_event_id_is_accepted(sequence: str) -> None:
    event = parse_event(raw(event_payload("ENTRY", event_id=f"GATE_A_02:{sequence}")))
    assert event.event_id == f"GATE_A_02:{sequence}"


@pytest.mark.parametrize(
    ("field", "value"),
    [("event_id", "hello GATE_A_02:1 !!!"), ("sensor_id", "hello GATE_A_02 !!!")],
)
def test_identifiers_must_match_the_entire_pattern(field: str, value: str) -> None:
    with pytest.raises(ContractViolation) as caught:
        parse_event(raw(event_payload("ENTRY", **{field: value})))
    assert caught.value.reason == DLQReason.INVALID_SCHEMA


def test_event_time_is_normalized_to_utc() -> None:
    event = parse_event(raw(event_payload("ENTRY", event_time="2026-11-19T18:42:10+01:00")))
    assert event.event_time == datetime(2026, 11, 19, 17, 42, 10, tzinfo=UTC)


def test_malformed_json_reason() -> None:
    with pytest.raises(ContractViolation) as caught:
        parse_event(b'{"broken":')
    assert caught.value.reason == DLQReason.MALFORMED_JSON


@pytest.mark.parametrize(
    ("payload", "reason"),
    [
        ('{"schema_version": 1}', DLQReason.MALFORMED_JSON),
        (b"\xff\xfe\x00", DLQReason.MALFORMED_JSON),
        (b"[1, 2]", DLQReason.INVALID_SCHEMA),
        (b'{"event_time": 12345}', DLQReason.INVALID_SCHEMA),
    ],
)
def test_bad_input_is_classified_as_contract_violation(
    payload: str | bytes, reason: DLQReason
) -> None:
    with pytest.raises(ContractViolation) as caught:
        parse_event(payload)
    assert caught.value.reason == reason


def test_unsupported_schema_version_reason() -> None:
    with pytest.raises(ContractViolation) as caught:
        parse_event(raw(event_payload(schema_version=2)))
    assert caught.value.reason == DLQReason.UNSUPPORTED_SCHEMA_VERSION


def test_unknown_event_type_reason() -> None:
    with pytest.raises(ContractViolation) as caught:
        parse_event(raw(event_payload(event_type="LOST")))
    assert caught.value.reason == DLQReason.UNKNOWN_EVENT_TYPE


def test_invalid_timestamp_reason() -> None:
    with pytest.raises(ContractViolation) as caught:
        parse_event(raw(event_payload(event_time="2026-11-19T17:42:10")))
    assert caught.value.reason == DLQReason.INVALID_TIMESTAMP


def test_invalid_timestamp_string_reason() -> None:
    with pytest.raises(ContractViolation) as caught:
        parse_event(raw(event_payload(event_time="not-a-date")))
    assert caught.value.reason == DLQReason.INVALID_TIMESTAMP


@pytest.mark.parametrize(
    ("event_type", "delta"),
    [("ENTRY", -1), ("ENTRY", 0), ("EXIT", 1), ("EXIT", 0)],
)
def test_delta_sign_mismatch_reason(event_type: str, delta: int) -> None:
    with pytest.raises(ContractViolation) as caught:
        parse_event(raw(event_payload(event_type, vehicle_delta=delta)))
    assert caught.value.reason == DLQReason.DELTA_SIGN_MISMATCH


@pytest.mark.parametrize(
    "payload",
    [
        {},
        event_payload("ENTRY", extra_field="not allowed"),
        event_payload("ENTRY", vehicle_delta="1"),
        event_payload("ENTRY", sensor_id="gate_lower"),
        event_payload("ENTRY", event_id="OTHER:123"),
        event_payload("SENSOR_STATUS", sensor_status="UNKNOWN"),
    ],
)
def test_invalid_schema_reason(payload: dict[str, object]) -> None:
    with pytest.raises(ContractViolation) as caught:
        parse_event(raw(payload))
    assert caught.value.reason == DLQReason.INVALID_SCHEMA


def test_raw_pydantic_validation_error_never_escapes() -> None:
    with pytest.raises(ContractViolation) as caught:
        parse_event(raw(event_payload("ENTRY", reported_occupancy="many")))
    assert caught.value.reason == DLQReason.INVALID_SCHEMA


def test_contract_violation_carries_reason_and_detail() -> None:
    violation = ContractViolation(DLQReason.INVALID_SCHEMA, "missing field")
    assert violation.reason == DLQReason.INVALID_SCHEMA
    assert violation.detail == "missing field"


def test_every_dlq_reason_has_metadata() -> None:
    assert set(REASON_META) == set(DLQReason)
    for metadata in REASON_META.values():
        assert isinstance(metadata.outcome, Outcome)
        assert isinstance(metadata.stage, Stage)
        assert isinstance(metadata.description, str)
        assert metadata.description


def test_sensor_status_enum() -> None:
    event = parse_event(raw(event_payload("SENSOR_STATUS", sensor_status="OFFLINE")))
    assert event.sensor_status == SensorStatus.OFFLINE
