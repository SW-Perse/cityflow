"""DLQ outcomes, stages, reasons, and contract exceptions."""

from dataclasses import dataclass
from enum import StrEnum


class Outcome(StrEnum):
    IGNORE = "IGNORE"
    REJECT = "REJECT"
    QUARANTINE = "QUARANTINE"
    ANOMALY = "ANOMALY"


class Stage(StrEnum):
    contract = "contract"
    reference = "reference"
    state = "state"
    batch = "batch"
    system = "system"


class DLQReason(StrEnum):
    DUPLICATE_EVENT = "DUPLICATE_EVENT"
    IMPOSSIBLE_COUNT = "IMPOSSIBLE_COUNT"
    INVALID_SCHEMA = "INVALID_SCHEMA"
    DELTA_SNAPSHOT_MISMATCH = "DELTA_SNAPSHOT_MISMATCH"
    SNAPSHOT_CONTRADICTION = "SNAPSHOT_CONTRADICTION"
    SUDDEN_DROP = "SUDDEN_DROP"
    CONTEXT_MISSING_VALIDITY = "CONTEXT_MISSING_VALIDITY"
    MALFORMED_JSON = "MALFORMED_JSON"
    UNKNOWN_EVENT_TYPE = "UNKNOWN_EVENT_TYPE"
    UNSUPPORTED_SCHEMA_VERSION = "UNSUPPORTED_SCHEMA_VERSION"
    UNKNOWN_PARKING = "UNKNOWN_PARKING"
    UNKNOWN_SENSOR = "UNKNOWN_SENSOR"
    SENSOR_PARKING_MISMATCH = "SENSOR_PARKING_MISMATCH"
    INVALID_TIMESTAMP = "INVALID_TIMESTAMP"
    STALE_EVENT = "STALE_EVENT"
    DELTA_SIGN_MISMATCH = "DELTA_SIGN_MISMATCH"
    PROCESSING_ERROR = "PROCESSING_ERROR"


@dataclass(frozen=True)
class ReasonMetadata:
    outcome: Outcome
    stage: Stage
    description: str


REASON_META: dict[DLQReason, ReasonMetadata] = {
    DLQReason.DUPLICATE_EVENT: ReasonMetadata(
        Outcome.IGNORE, Stage.state, "Event id was already processed"
    ),
    DLQReason.IMPOSSIBLE_COUNT: ReasonMetadata(
        Outcome.QUARANTINE, Stage.state, "Reported occupancy is outside capacity bounds"
    ),
    DLQReason.INVALID_SCHEMA: ReasonMetadata(
        Outcome.REJECT, Stage.contract, "Payload does not match the event contract"
    ),
    DLQReason.DELTA_SNAPSHOT_MISMATCH: ReasonMetadata(
        Outcome.ANOMALY, Stage.state, "Snapshot and computed occupancy diverge beyond the threshold"
    ),
    DLQReason.SNAPSHOT_CONTRADICTION: ReasonMetadata(
        Outcome.ANOMALY, Stage.state, "Snapshots conflict for the same moment"
    ),
    DLQReason.SUDDEN_DROP: ReasonMetadata(
        Outcome.ANOMALY, Stage.state, "Occupancy dropped sharply without matching exits"
    ),
    DLQReason.CONTEXT_MISSING_VALIDITY: ReasonMetadata(
        Outcome.REJECT, Stage.batch, "Context row has no validity period"
    ),
    DLQReason.MALFORMED_JSON: ReasonMetadata(
        Outcome.REJECT, Stage.contract, "Payload cannot be parsed as JSON"
    ),
    DLQReason.UNKNOWN_EVENT_TYPE: ReasonMetadata(
        Outcome.REJECT, Stage.contract, "Event type is outside the contract enum"
    ),
    DLQReason.UNSUPPORTED_SCHEMA_VERSION: ReasonMetadata(
        Outcome.REJECT, Stage.contract, "Schema version is unknown"
    ),
    DLQReason.UNKNOWN_PARKING: ReasonMetadata(
        Outcome.REJECT, Stage.reference, "Parking id is absent from the referential"
    ),
    DLQReason.UNKNOWN_SENSOR: ReasonMetadata(
        Outcome.REJECT, Stage.reference, "Sensor id is absent from the referential"
    ),
    DLQReason.SENSOR_PARKING_MISMATCH: ReasonMetadata(
        Outcome.REJECT, Stage.reference, "Sensor belongs to a different parking"
    ),
    DLQReason.INVALID_TIMESTAMP: ReasonMetadata(
        Outcome.REJECT, Stage.contract, "Event time is malformed or lacks timezone information"
    ),
    DLQReason.STALE_EVENT: ReasonMetadata(
        Outcome.QUARANTINE, Stage.state, "Event is older than the accepted lateness window"
    ),
    DLQReason.DELTA_SIGN_MISMATCH: ReasonMetadata(
        Outcome.REJECT, Stage.contract, "Vehicle delta has the wrong sign for the event type"
    ),
    DLQReason.PROCESSING_ERROR: ReasonMetadata(
        Outcome.REJECT, Stage.system, "An unexpected processing exception occurred"
    ),
}


class ContractViolation(Exception):
    """A contract failure classified by a DLQ reason."""

    def __init__(self, reason: DLQReason, detail: str) -> None:
        self.reason = reason
        self.detail = detail
        super().__init__(f"{reason.value}: {detail}")
