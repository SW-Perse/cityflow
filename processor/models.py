"""Plain data types shared by the processor stages."""

from collections import Counter
from dataclasses import dataclass, field
from datetime import datetime

from contracts.dlq import DLQReason
from contracts.events import ParkingEvent


@dataclass(frozen=True)
class Inbound:
    """One Kafka message, detached from the client library so the pipeline is testable."""

    topic: str
    partition: int
    offset: int
    key: bytes | None
    value: bytes | None


@dataclass(frozen=True)
class ReferenceData:
    """Parkings and sensors from the referential. Sensors map to (parking_id, active)."""

    parkings: frozenset[str]
    sensors: dict[str, tuple[str, bool]]


@dataclass(frozen=True)
class Accepted:
    inbound: Inbound
    event: ParkingEvent


@dataclass(frozen=True)
class Rejected:
    inbound: Inbound
    reason: DLQReason
    detail: str
    parking_id: str | None = None


Item = Accepted | Rejected


@dataclass(frozen=True)
class DlqRecord:
    inbound: Inbound
    reason: str
    outcome: str
    detail: str
    parking_id: str | None


@dataclass(frozen=True)
class AnomalyRow:
    event_time: datetime
    detected_at: datetime
    parking_id: str
    sensor_id: str
    event_id: str
    anomaly_type: str
    severity: str
    details: str


@dataclass(frozen=True)
class EventOutcome:
    """One line of the per-event structured log."""

    partition: int
    offset: int
    event_id: str | None
    parking_id: str | None
    outcome: str
    reason: str | None


@dataclass
class BatchResult:
    """Everything a committed PostgreSQL batch asks the other stages to do."""

    ingested_at: datetime
    history: list[ParkingEvent] = field(default_factory=list)
    anomalies: list[AnomalyRow] = field(default_factory=list)
    dlq: list[DlqRecord] = field(default_factory=list)
    outcomes: list[EventOutcome] = field(default_factory=list)
    stats: Counter[str] = field(default_factory=Counter)

    def merge(self, other: "BatchResult") -> None:
        self.history.extend(other.history)
        self.anomalies.extend(other.anomalies)
        self.dlq.extend(other.dlq)
        self.outcomes.extend(other.outcomes)
        self.stats.update(other.stats)
