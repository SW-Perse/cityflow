"""The batch transaction against a real PostgreSQL, created from the project's own DDL.

Each test gets a throwaway database. Needs PostgreSQL (`docker compose --profile core up`), or
any server reachable through PROCESSOR_TEST_ADMIN_DSN (a superuser connection string).
"""

import threading
from concurrent.futures import ThreadPoolExecutor
from dataclasses import replace
from datetime import timedelta

import psycopg
import pytest
from processor_testkit import NOW, T0, entry, make_event, query, snapshot

import processor.store as store_module
from contracts.dlq import DLQReason
from contracts.events import EventType, SensorStatus
from processor.models import Accepted, Inbound, Rejected
from processor.rules import Thresholds
from processor.store import PostgresStore, SchemaOutOfDate, StateGuardViolation

pytestmark = pytest.mark.integration

PARKING = "PERRACHE_01"


def live(dsn: str) -> dict:
    columns = (
        "computed_occupancy, reported_occupancy, status, status_reason, delta_since_reported, "
        "last_event_time"
    )
    row = query(dsn, f"SELECT {columns} FROM parking_live_status WHERE parking_id = %s", (PARKING,))
    keys = columns.replace(" ", "").split(",")
    return dict(zip(keys, row[0], strict=True))


def accepted(event, offset: int) -> Accepted:
    payload = event.model_dump_json().encode()
    return Accepted(Inbound("parking-events", 0, offset, PARKING.encode(), payload), event)


def start_with_snapshot(store: PostgresStore, value: int) -> None:
    store.apply_batch([accepted(snapshot(value, seq=0, at=T0), 0)], NOW)


# ----- happy path ----------------------------------------------------------------------


def test_first_snapshot_sets_the_baseline_and_entries_move_it(store, dsn) -> None:
    items = [
        accepted(snapshot(200, seq=0, at=T0), 0),
        accepted(entry(1, seq=1, at=T0 + timedelta(seconds=1)), 1),
        accepted(entry(1, seq=2, at=T0 + timedelta(seconds=2)), 2),
    ]
    result = store.apply_batch(items, NOW)

    state = live(dsn)
    assert (state["computed_occupancy"], state["status"]) == (202, "OK")
    assert state["delta_since_reported"] == 2
    assert state["last_event_time"] == T0 + timedelta(seconds=2)
    assert len(result.history) == 3
    assert result.stats["outcome.APPLIED"] == 3
    assert query(dsn, "SELECT count(*) FROM processed_events")[0][0] == 3


def test_sensor_liveness_and_status_are_recorded(store, dsn) -> None:
    status = make_event(EventType.SENSOR_STATUS, sensor_status=SensorStatus.DEGRADED, at=T0)
    store.apply_batch([accepted(status, 0)], NOW)
    row = query(dsn, "SELECT last_seen_at, last_status FROM sensors WHERE sensor_id = 'GATE_A_01'")
    assert row[0] == (NOW, "DEGRADED")


# ----- brief: dedup after reconnection, no double counting --------------------------------


def test_a_replayed_batch_is_ignored_but_still_returned_for_clickhouse(store, dsn) -> None:
    items = [
        accepted(snapshot(200, seq=0, at=T0), 0),
        accepted(entry(5, seq=1, at=T0 + timedelta(seconds=1)), 1),
    ]
    store.apply_batch(items, NOW)
    replay = store.apply_batch(items, NOW + timedelta(seconds=5))

    assert live(dsn)["computed_occupancy"] == 205  # counted once
    assert replay.stats["outcome.IGNORE"] == 2
    assert replay.stats["outcome.APPLIED"] == 0
    assert len(replay.history) == 2  # heals a crash between PostgreSQL and ClickHouse
    assert query(dsn, "SELECT count(*) FROM processed_events")[0][0] == 2


def test_the_same_event_twice_in_one_batch_counts_once(store, dsn) -> None:
    items = [
        accepted(snapshot(200, seq=0, at=T0), 0),
        accepted(entry(1, seq=1, at=T0 + timedelta(seconds=1)), 1),
        accepted(entry(1, seq=1, at=T0 + timedelta(seconds=1)), 2),
    ]
    result = store.apply_batch(items, NOW)
    assert live(dsn)["computed_occupancy"] == 201
    assert result.stats["outcome.IGNORE"] == 1
    assert len(result.history) == 2  # the duplicate is not queued twice


def test_two_processors_racing_on_the_same_events_apply_them_once(dsn) -> None:
    items = [
        accepted(snapshot(200, seq=0, at=T0), 0),
        accepted(entry(7, seq=1, at=T0 + timedelta(seconds=1)), 1),
    ]
    barrier = threading.Barrier(2)

    def worker() -> None:
        instance = PostgresStore(dsn, Thresholds())
        try:
            barrier.wait()
            instance.apply_batch(items, NOW)
        finally:
            instance.close()

    with ThreadPoolExecutor(max_workers=2) as pool:
        for future in [pool.submit(worker), pool.submit(worker)]:
            future.result()

    assert live(dsn)["computed_occupancy"] == 207


# ----- brief: impossible counters --------------------------------------------------------


def test_over_capacity_is_quarantined_alerted_and_never_reaches_history(store, dsn) -> None:
    start_with_snapshot(store, 990)
    bad = accepted(entry(20, seq=1, at=T0 + timedelta(seconds=5)), 1)
    result = store.apply_batch([bad], NOW)

    state = live(dsn)
    assert state["computed_occupancy"] == 990  # state not updated
    assert (state["status"], state["status_reason"]) == ("INCERTAIN", "IMPOSSIBLE_COUNT")
    assert result.history == []
    assert [a.anomaly_type for a in result.anomalies] == ["IMPOSSIBLE_COUNT"]
    assert result.anomalies[0].severity == "CRITICAL"

    dlq = query(dsn, "SELECT reason, outcome, raw_payload FROM dlq_events")
    assert [(r[0], r[1]) for r in dlq] == [("IMPOSSIBLE_COUNT", "QUARANTINE")]
    assert bytes(dlq[0][2]) == bad.inbound.value  # the exact payload is kept

    alerts = query(dsn, "SELECT type, severity, closed_at FROM alerts")
    assert alerts == [("IMPOSSIBLE_COUNT", "CRITICAL", None)]

    # Redelivery: no second DLQ row, no second alert, nothing in history, but the critical
    # anomaly row is re-sent to ClickHouse so a crash between the two stores heals.
    replay = store.apply_batch([bad], NOW + timedelta(seconds=5))
    assert replay.history == []
    assert [a.anomaly_type for a in replay.anomalies] == ["IMPOSSIBLE_COUNT"]
    assert query(dsn, "SELECT count(*) FROM dlq_events")[0][0] == 1
    assert query(dsn, "SELECT count(*) FROM alerts")[0][0] == 1


def test_snapshot_zero_after_740_is_flagged_then_recovers_on_a_consistent_snapshot(
    store, dsn
) -> None:
    start_with_snapshot(store, 740)
    drop = accepted(snapshot(0, seq=1, at=T0 + timedelta(seconds=30)), 1)
    result = store.apply_batch([drop], NOW)

    state = live(dsn)
    assert (state["computed_occupancy"], state["status"]) == (740, "INCERTAIN")  # not "empty"
    assert state["status_reason"] == "SUDDEN_DROP"
    assert len(result.history) == 1  # the suspicious snapshot is kept in history
    assert query(dsn, "SELECT type, closed_at FROM alerts") == [("SUDDEN_DROP", None)]

    recovery = accepted(snapshot(745, seq=2, at=T0 + timedelta(minutes=5)), 2)
    store.apply_batch([recovery], NOW + timedelta(minutes=5))
    state = live(dsn)
    assert (state["computed_occupancy"], state["status"], state["status_reason"]) == (
        745,
        "OK",
        None,
    )
    assert query(dsn, "SELECT closed_at IS NOT NULL FROM alerts") == [(True,)]


# ----- DLQ handling ------------------------------------------------------------------------


def test_rejected_messages_are_stored_once_per_kafka_offset(store, dsn) -> None:
    raw = b"\xff\x00{not json"
    rejected = Rejected(
        Inbound("parking-events", 2, 41, None, raw), DLQReason.MALFORMED_JSON, "bad \x00 json", None
    )
    store.apply_batch([rejected], NOW)
    store.apply_batch([rejected], NOW)  # the batch is redelivered after a crash

    rows = query(
        dsn,
        "SELECT reason, outcome, partition, kafka_offset, raw_payload, processor_version "
        "FROM dlq_events",
    )
    assert len(rows) == 1
    assert rows[0][:4] == ("MALFORMED_JSON", "REJECT", 2, 41)
    assert bytes(rows[0][4]) == raw
    assert rows[0][5] == store_module.PROCESSOR_VERSION


def test_stale_events_are_history_only(store, dsn) -> None:
    old = accepted(snapshot(500, seq=0, at=NOW - timedelta(days=2)), 0)
    result = store.apply_batch([old], NOW)

    assert len(result.history) == 1
    assert live(dsn)["status_reason"] == "AWAITING_FIRST_EVENT"  # state untouched
    assert query(dsn, "SELECT reason, outcome FROM dlq_events") == [("STALE_EVENT", "QUARANTINE")]


def test_a_parking_removed_after_the_cache_loaded_goes_to_the_dlq(store, dsn) -> None:
    ghost = accepted(
        snapshot(
            10,
            seq=0,
            at=T0,
        ),
        0,
    )
    ghost = Accepted(ghost.inbound, ghost.event.model_copy(update={"parking_id": "GONE_01"}))
    store.apply_batch([ghost], NOW)
    assert query(dsn, "SELECT reason FROM dlq_events") == [("UNKNOWN_PARKING",)]


# ----- atomicity and startup checks ----------------------------------------------------------


def test_a_failure_inside_the_transaction_rolls_everything_back(store, dsn, monkeypatch) -> None:
    real_decide = store_module.decide

    def broken(event, state, ingested_at, thresholds):
        decision = real_decide(event, state, ingested_at, thresholds)
        return replace(decision, state=replace(decision.state, computed_occupancy=10**6))

    monkeypatch.setattr(store_module, "decide", broken)
    with pytest.raises(StateGuardViolation):
        store.apply_batch([accepted(snapshot(100, seq=0, at=T0), 0)], NOW)

    assert query(dsn, "SELECT count(*) FROM processed_events")[0][0] == 0  # ledger rolled back
    assert live(dsn)["status_reason"] == "AWAITING_FIRST_EVENT"


def test_schema_check_detects_a_database_from_an_older_ddl(store, dsn) -> None:
    store.verify_schema()
    with psycopg.connect(dsn, autocommit=True) as conn:
        conn.execute("ALTER TABLE processed_events DROP COLUMN outcome")
    with pytest.raises(SchemaOutOfDate, match="down -v"):
        store.verify_schema()


def test_reference_is_loaded_from_postgres(store) -> None:
    reference = store.load_reference()
    assert PARKING in reference.parkings
    assert reference.sensors["GATE_A_01"] == (PARKING, True)
