"""Pipeline stages 1 and 2: parse and contract-check, then reference-check one Kafka message.

Never raises: any failure becomes a Rejected item with a DLQ reason, so a bad message cannot
stop the pipeline (brief section 3, "une ligne invalide ne doit pas faire tomber le pipeline").
"""

import traceback
from datetime import UTC, datetime, timedelta

from contracts.dlq import ContractViolation, DLQReason
from contracts.parsing import parse_event

from .models import Accepted, Inbound, Item, ReferenceData, Rejected

# Anything older cannot be a real sensor reading and is outside ClickHouse's useful range.
EARLIEST_EVENT_TIME = datetime(2000, 1, 1, tzinfo=UTC)
MAX_TEXT = 2_000


def clean_text(text: str, limit: int = MAX_TEXT) -> str:
    """Make diagnostic text safe for PostgreSQL (no NUL bytes) and bounded in size."""
    return text.replace("\x00", "\ufffd")[:limit]


def _parking_hint(inbound: Inbound) -> str | None:
    if inbound.key is None:
        return None
    try:
        return inbound.key.decode("utf-8")
    except UnicodeDecodeError:
        return None


def classify(
    inbound: Inbound, reference: ReferenceData, ingested_at: datetime, *, future_skew_s: int
) -> Item:
    try:
        event = parse_event(inbound.value)  # type: ignore[arg-type]  # None -> MALFORMED_JSON
    except ContractViolation as violation:
        return Rejected(
            inbound, violation.reason, clean_text(violation.detail), _parking_hint(inbound)
        )
    except Exception:  # the plan's catch-all: any surprise becomes PROCESSING_ERROR, not a crash
        return Rejected(
            inbound,
            DLQReason.PROCESSING_ERROR,
            clean_text(traceback.format_exc()),
            _parking_hint(inbound),
        )

    if event.parking_id not in reference.parkings:
        return Rejected(
            inbound, DLQReason.UNKNOWN_PARKING, f"unknown parking {event.parking_id!r}", None
        )
    sensor = reference.sensors.get(event.sensor_id)
    if sensor is None or not sensor[1]:
        why = "unknown" if sensor is None else "inactive"
        return Rejected(
            inbound,
            DLQReason.UNKNOWN_SENSOR,
            f"{why} sensor {event.sensor_id!r}",
            event.parking_id,
        )
    if sensor[0] != event.parking_id:
        return Rejected(
            inbound,
            DLQReason.SENSOR_PARKING_MISMATCH,
            f"sensor {event.sensor_id!r} belongs to {sensor[0]!r}, not {event.parking_id!r}",
            event.parking_id,
        )

    if event.event_time > ingested_at + timedelta(seconds=future_skew_s):
        return Rejected(
            inbound,
            DLQReason.INVALID_TIMESTAMP,
            f"event_time {event.event_time.isoformat()} is over {future_skew_s}s in the future",
            event.parking_id,
        )
    if event.event_time < EARLIEST_EVENT_TIME:
        return Rejected(
            inbound,
            DLQReason.INVALID_TIMESTAMP,
            f"event_time {event.event_time.isoformat()} is implausibly old",
            event.parking_id,
        )
    return Accepted(inbound, event)
