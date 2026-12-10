"""The vertical slice without Kafka and ClickHouse: the real simulator stream and the real
fault-injector payloads, through the real pipeline, into a real PostgreSQL.

This is the J4 exit check ("simulated events in the database, duplicates ignored, bad events in
the DLQ") for everything except the Kafka and ClickHouse adapters.
"""

from collections import Counter
from datetime import UTC, datetime, timedelta

import pytest
from processor_testkit import query, snapshot

from contracts.events import EventType, ParkingEvent
from contracts.parsing import build_event_id
from processor.config import Settings
from processor.models import BatchResult, Inbound
from processor.pipeline import BatchProcessor
from simulator.faults import FaultType, craft_fault_payloads
from simulator.generator import ParkingEventGenerator

pytestmark = pytest.mark.integration

START = datetime(2026, 12, 10, 6, 0, tzinfo=UTC)
PARKING = "PERRACHE_01"
CAPACITY = 1000
INJECTION_SEQUENCE = (1 << 128) + 12345  # same reserved range as scripts/inject_fault.py


class CollectingHistory:
    retryable = (Exception,)

    def __init__(self) -> None:
        self.events: list[ParkingEvent] = []
        self.anomalies: list = []

    def insert(self, result: BatchResult) -> None:
        self.events.extend(result.history)
        self.anomalies.extend(result.anomalies)

    def reset(self) -> None:
        pass


class CollectingDlq:
    def __init__(self) -> None:
        self.records: list = []

    def publish(self, result: BatchResult) -> None:
        self.records.extend(result.dlq)


class Rig:
    def __init__(self, store, now: datetime) -> None:
        settings = Settings(
            _env_file=None,
            postgres_db="x",
            postgres_user="x",
            postgres_password="x",
            clickhouse_db="x",
            clickhouse_user="x",
            clickhouse_password="x",
        )
        self.history = CollectingHistory()
        self.dlq = CollectingDlq()
        self.offsets: Counter[int] = Counter()
        self.stats: Counter[str] = Counter()
        self.processor = BatchProcessor(settings, store, self.history, self.dlq, clock=lambda: now)

    def feed(self, payloads: list[bytes], parking_id: str = PARKING, partition: int = 0) -> None:
        for start in range(0, len(payloads), 500):  # the same batch size as the real loop
            batch = []
            for payload in payloads[start : start + 500]:
                batch.append(
                    Inbound(
                        "parking-events",
                        partition,
                        self.offsets[partition],
                        parking_id.encode(),
                        payload,
                    )
                )
                self.offsets[partition] += 1
            self.stats.update(self.processor.process(batch).stats)


def stream(duration_s: int) -> tuple[ParkingEventGenerator, list[ParkingEvent]]:
    generator = ParkingEventGenerator(42, START)
    return generator, list(generator.iter_events(duration_s))


def feed_stream(rig: Rig, events: list[ParkingEvent]) -> None:
    for parking in {event.parking_id for event in events}:
        payloads = [e.model_dump_json().encode() for e in events if e.parking_id == parking]
        rig.feed(payloads, parking_id=parking)


def live(dsn: str, parking: str = PARKING) -> tuple:
    return query(
        dsn,
        "SELECT computed_occupancy, status, status_reason FROM parking_live_status "
        "WHERE parking_id = %s",
        (parking,),
    )[0]


def template(at: datetime, sequence: int = INJECTION_SEQUENCE) -> ParkingEvent:
    """The event scripts/inject_fault.py builds before applying a fault."""
    return ParkingEvent(
        schema_version=1,
        event_id=build_event_id("GATE_A_01", sequence),
        event_time=at,
        parking_id=PARKING,
        sensor_id="GATE_A_01",
        event_type=EventType.SNAPSHOT,
        reported_occupancy=round(CAPACITY * 0.25),
    )


@pytest.fixture
def rig(store):
    return Rig(store, START + timedelta(hours=5))


# ----- nominal scenario ---------------------------------------------------------------------


def test_the_nominal_stream_is_fully_accepted_and_tracks_true_occupancy(rig, dsn) -> None:
    generator, events = stream(4 * 3600)  # covers the morning peak
    feed_stream(rig, events)

    assert query(dsn, "SELECT count(*) FROM dlq_events")[0][0] == 0
    assert query(dsn, "SELECT count(*) FROM alerts")[0][0] == 0
    assert rig.history.anomalies == []  # no false positives on healthy data
    assert query(dsn, "SELECT count(*) FROM processed_events")[0][0] == len(events)
    assert len(rig.history.events) == len(events)
    for parking, true_occupancy in generator.true_occupancy.items():
        computed, status, reason = live(dsn, parking)
        assert computed == true_occupancy, parking
        assert (status, reason) == ("OK", None), parking


def test_replaying_the_whole_stream_changes_nothing(rig, dsn) -> None:
    generator, events = stream(3600)
    feed_stream(rig, events)
    before = {p: live(dsn, p) for p in generator.true_occupancy}

    feed_stream(rig, events)  # e.g. the producer reconnected and resent everything

    assert {p: live(dsn, p) for p in generator.true_occupancy} == before
    assert query(dsn, "SELECT count(*) FROM processed_events")[0][0] == len(events)
    assert rig.stats["outcome.IGNORE"] == len(events)


# ----- the fault injector's scenarios --------------------------------------------------------


def test_duplicate_injection_counts_once(rig, dsn) -> None:
    generator, events = stream(1800)
    feed_stream(rig, events)
    before = live(dsn)[0]

    at = generator.current_time + timedelta(seconds=1)
    rig.feed(craft_fault_payloads(template(at), FaultType.DUPLICATE, count=20))

    assert live(dsn)[0] == before + 1  # 20 copies, one vehicle
    assert rig.stats["outcome.IGNORE"] == 19


def test_malformed_and_invalid_messages_go_to_the_dlq_and_the_pipeline_continues(rig, dsn) -> None:
    generator, events = stream(600)
    feed_stream(rig, events)
    at = generator.current_time + timedelta(seconds=1)

    rig.feed(craft_fault_payloads(template(at), FaultType.MALFORMED))
    rig.feed(craft_fault_payloads(template(at, INJECTION_SEQUENCE + 1), FaultType.INVALID_SCHEMA))
    rig.feed(craft_fault_payloads(template(at, INJECTION_SEQUENCE + 2), FaultType.ENTRY, count=3))

    reasons = [r[0] for r in query(dsn, "SELECT reason FROM dlq_events ORDER BY dlq_id")]
    assert reasons == ["MALFORMED_JSON", "INVALID_SCHEMA"]
    assert len(rig.dlq.records) == 2
    assert query(dsn, "SELECT count(*) FROM processed_events")[0][0] == len(events) + 3


def test_over_capacity_injection_is_quarantined_and_flagged(rig, dsn) -> None:
    generator, events = stream(1800)
    feed_stream(rig, events)
    before = live(dsn)[0]
    history_before = len(rig.history.events)

    at = generator.current_time + timedelta(seconds=1)
    rig.feed(craft_fault_payloads(template(at), FaultType.OVER_CAPACITY, capacity=CAPACITY))

    computed, status, reason = live(dsn)
    assert (computed, status, reason) == (before, "INCERTAIN", "IMPOSSIBLE_COUNT")
    assert len(rig.history.events) == history_before  # never in history
    assert query(dsn, "SELECT type, severity FROM alerts") == [("IMPOSSIBLE_COUNT", "CRITICAL")]
    assert query(dsn, "SELECT reason, outcome FROM dlq_events") == [
        ("IMPOSSIBLE_COUNT", "QUARANTINE")
    ]


def test_sudden_drop_injection_is_never_shown_as_an_empty_parking(rig, dsn) -> None:
    generator, events = stream(1800)
    feed_stream(rig, events)
    before = live(dsn)[0]

    at = generator.current_time + timedelta(seconds=1)
    rig.feed(craft_fault_payloads(template(at), FaultType.SUDDEN_DROP, capacity=CAPACITY))

    computed, status, reason = live(dsn)
    assert computed == before  # not 0
    assert (status, reason) == ("INCERTAIN", "SUDDEN_DROP")
    open_alerts = {r[0] for r in query(dsn, "SELECT type FROM alerts WHERE closed_at IS NULL")}
    assert "SUDDEN_DROP" in open_alerts

    # Healthy data resumes: the next consistent snapshot restores the status and closes alerts.
    healthy = snapshot(before, seq=INJECTION_SEQUENCE + 9, at=at + timedelta(minutes=5))
    rig.feed([healthy.model_dump_json().encode()])
    assert live(dsn)[1:] == ("OK", None)
    assert query(dsn, "SELECT count(*) FROM alerts WHERE closed_at IS NULL")[0][0] == 0
