"""Stages 1-2: every kind of bad message becomes a DLQ reason, never an exception."""

import json
from datetime import timedelta

import pytest
from processor_testkit import NOW, T0, entry, snapshot

from contracts.dlq import DLQReason
from processor.classify import classify
from processor.models import Accepted, Inbound, ReferenceData, Rejected
from simulator.faults import FaultType, craft_fault_payload

REFERENCE = ReferenceData(
    frozenset({"PERRACHE_01", "PART_DIEU_01"}),
    {
        "GATE_A_01": ("PERRACHE_01", True),
        "GATE_A_02": ("PERRACHE_01", False),
        "GATE_B_01": ("PART_DIEU_01", True),
    },
)


def inbound(value: bytes | None, offset: int = 0, key: bytes | None = b"PERRACHE_01") -> Inbound:
    return Inbound("parking-events", 0, offset, key, value)


def run(value: bytes | None):
    return classify(inbound(value), REFERENCE, NOW, future_skew_s=300)


def payload(event) -> bytes:
    return event.model_dump_json().encode()


def test_valid_event_is_accepted() -> None:
    item = run(payload(entry(1, at=T0)))
    assert isinstance(item, Accepted)
    assert item.event.event_id == "GATE_A_01:1"


@pytest.mark.parametrize(
    ("value", "reason"),
    [
        (b'{"schema_version":', DLQReason.MALFORMED_JSON),
        (None, DLQReason.MALFORMED_JSON),  # Kafka tombstone
        (b"\xff\xfe\x00", DLQReason.MALFORMED_JSON),
        (b"[1,2]", DLQReason.INVALID_SCHEMA),
        (b'{"schema_version":2}', DLQReason.UNSUPPORTED_SCHEMA_VERSION),
    ],
)
def test_unparseable_payloads_are_rejected_with_their_reason(value, reason) -> None:
    item = run(value)
    assert isinstance(item, Rejected)
    assert item.reason is reason
    assert item.inbound.value == value  # the raw payload is kept for the DLQ


def test_injected_faults_are_classified_like_the_contract_tests_expect() -> None:
    event = entry(1, at=T0)
    malformed = run(craft_fault_payload(event, FaultType.MALFORMED))
    invalid = run(craft_fault_payload(event, FaultType.INVALID_SCHEMA))
    assert malformed.reason is DLQReason.MALFORMED_JSON
    assert invalid.reason is DLQReason.INVALID_SCHEMA


def test_reference_checks() -> None:
    def with_ids(parking: str, sensor: str) -> bytes:
        body = json.loads(payload(entry(1, at=T0)))
        body.update(parking_id=parking, sensor_id=sensor, event_id=f"{sensor}:1")
        return json.dumps(body).encode()

    assert run(with_ids("NOWHERE_01", "GATE_A_01")).reason is DLQReason.UNKNOWN_PARKING
    assert run(with_ids("PERRACHE_01", "GATE_Z_99")).reason is DLQReason.UNKNOWN_SENSOR
    assert run(with_ids("PERRACHE_01", "GATE_A_02")).reason is DLQReason.UNKNOWN_SENSOR  # inactive
    assert run(with_ids("PERRACHE_01", "GATE_B_01")).reason is DLQReason.SENSOR_PARKING_MISMATCH


def test_event_time_must_be_plausible() -> None:
    far_future = run(payload(snapshot(10, at=NOW + timedelta(seconds=301))))
    assert far_future.reason is DLQReason.INVALID_TIMESTAMP
    near_future = run(payload(snapshot(10, at=NOW + timedelta(seconds=299))))
    assert isinstance(near_future, Accepted)

    ancient = run(payload(snapshot(10, at=T0.replace(year=1999))))
    assert ancient.reason is DLQReason.INVALID_TIMESTAMP


def test_diagnostic_text_never_contains_nul_bytes() -> None:
    body = json.loads(payload(entry(1, at=T0)))
    body["event_type"] = "EN\u0000TRY"
    item = run(json.dumps(body).encode())
    assert isinstance(item, Rejected)
    assert "\x00" not in item.detail


def test_rejection_keeps_the_parking_key_for_the_dlq_topic() -> None:
    item = run(b"not json")
    assert item.parking_id == "PERRACHE_01"
