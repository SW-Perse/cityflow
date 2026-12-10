"""Rules from plan section 6: bounds, snapshot reconciliation, sudden drop, INCERTAIN recovery."""

from datetime import timedelta

from processor_testkit import (
    NOW,
    T0,
    THRESHOLDS,
    awaiting_state,
    entry,
    exit_,
    make_event,
    make_state,
    snapshot,
)

from contracts.events import EventType, SensorStatus
from processor.rules import (
    QUALITY_ALERT_TYPES,
    LedgerOutcome,
    Thresholds,
    decide,
    ledger_to_history,
)


def run(event, state):
    return decide(event, state, NOW, THRESHOLDS)


# ----- counting ---------------------------------------------------------------------


def test_entry_and_exit_move_computed_occupancy() -> None:
    after_entry = run(entry(3), make_state()).state
    assert (after_entry.computed_occupancy, after_entry.delta_since_reported) == (503, 3)

    after_exit = run(exit_(-2), after_entry).state
    assert (after_exit.computed_occupancy, after_exit.delta_since_reported) == (501, 1)
    assert after_exit.status == "OK"


def test_entry_reaching_saturation_threshold_sets_sature() -> None:
    decision = run(entry(1), make_state(computed_occupancy=949, reported_occupancy=949))
    assert decision.state.status == "SATURE"
    assert decision.outcome is LedgerOutcome.APPLIED


# ----- brief: never negative or over capacity without an explicit alert ----------------


def test_entries_over_capacity_are_quarantined_with_critical_alert() -> None:
    state = make_state(computed_occupancy=999, reported_occupancy=999)
    decision = run(entry(5), state)

    assert decision.outcome is LedgerOutcome.QUARANTINE
    assert decision.reason == "IMPOSSIBLE_COUNT"
    assert decision.history is False  # D4: never in ClickHouse history
    assert decision.state.computed_occupancy == 999  # state not updated
    assert (decision.state.status, decision.state.status_reason) == (
        "INCERTAIN",
        "IMPOSSIBLE_COUNT",
    )
    assert decision.alert is not None and decision.alert.severity == "CRITICAL"


def test_exit_below_zero_is_quarantined() -> None:
    state = make_state(computed_occupancy=2, reported_occupancy=2)
    decision = run(exit_(-3), state)
    assert decision.reason == "IMPOSSIBLE_COUNT"
    assert decision.state.computed_occupancy == 2


def test_snapshot_outside_capacity_is_quarantined_not_applied() -> None:
    for value in (1001, -1, 10**12):
        decision = run(snapshot(value), make_state())
        assert decision.outcome is LedgerOutcome.QUARANTINE, value
        assert decision.state.computed_occupancy == 500
        assert decision.state.status == "INCERTAIN"


def test_single_delta_larger_than_capacity_is_quarantined_even_without_baseline() -> None:
    decision = run(entry(10**9), awaiting_state())
    assert decision.reason == "IMPOSSIBLE_COUNT"


# ----- brief scenario: snapshot 0 while 740 vehicles were present -----------------------


def test_snapshot_zero_after_740_is_a_sudden_drop_never_an_empty_parking() -> None:
    state = make_state(computed_occupancy=740, reported_occupancy=740)
    decision = run(snapshot(0, at=T0 + timedelta(seconds=30)), state)

    assert decision.outcome is LedgerOutcome.ANOMALY
    assert decision.reason == "SUDDEN_DROP"
    assert decision.history is True  # stored and flagged, not discarded
    assert decision.state.status == "INCERTAIN"
    assert decision.state.computed_occupancy == 740  # no automatic correction to 0
    assert decision.alert is not None


def test_a_drop_explained_by_exits_is_not_an_anomaly() -> None:
    state = make_state(computed_occupancy=340, reported_occupancy=740, delta_since_reported=-400)
    decision = run(snapshot(340, at=T0 + timedelta(seconds=30)), state)
    assert decision.outcome is LedgerOutcome.APPLIED
    assert decision.state.status == "OK"


def test_a_slow_drop_outside_the_window_is_judged_against_computed_occupancy() -> None:
    state = make_state(computed_occupancy=740, reported_occupancy=740)
    decision = run(snapshot(0, at=T0 + timedelta(minutes=10)), state)
    assert decision.reason == "DELTA_SNAPSHOT_MISMATCH"
    assert decision.state.status == "INCERTAIN"


# ----- brief: delta vs snapshot coherence -------------------------------------------------


def test_consistent_snapshot_aligns_computed_and_resets_drift() -> None:
    state = make_state(computed_occupancy=510, reported_occupancy=500, delta_since_reported=10)
    decision = run(snapshot(530, at=T0 + timedelta(minutes=5)), state)  # within max(20, 5%)=50
    assert decision.outcome is LedgerOutcome.APPLIED
    assert decision.state.computed_occupancy == 530
    assert decision.state.delta_since_reported == 0
    assert decision.state.reported_occupancy == 530


def test_snapshot_beyond_tolerance_is_an_anomaly_without_auto_correction() -> None:
    state = make_state(computed_occupancy=500, reported_occupancy=500)
    decision = run(snapshot(700, at=T0 + timedelta(minutes=5)), state)
    assert decision.reason == "DELTA_SNAPSHOT_MISMATCH"
    assert decision.state.computed_occupancy == 500
    assert decision.state.reported_occupancy == 700  # the reading is recorded
    assert decision.state.status == "INCERTAIN"
    assert decision.alert is not None and decision.alert.severity == "WARNING"


def test_two_contradicting_snapshots_within_30_seconds() -> None:
    state = make_state(computed_occupancy=500, reported_occupancy=500)
    decision = run(snapshot(700, at=T0 + timedelta(seconds=10)), state)
    assert decision.reason == "SNAPSHOT_CONTRADICTION"
    assert decision.state.status == "INCERTAIN"


def test_tolerance_is_the_larger_of_20_vehicles_and_5_percent() -> None:
    assert THRESHOLDS.tolerance(100) == 20
    assert THRESHOLDS.tolerance(1000) == 50
    assert Thresholds(drift_min_vehicles=5, drift_pct=0.01).tolerance(1000) == 10


# ----- INCERTAIN: entered by anomalies, left only by a consistent snapshot -----------------


def test_consistent_snapshot_recovers_incertain_and_closes_quality_alerts() -> None:
    state = make_state(
        status="INCERTAIN",
        status_reason="SUDDEN_DROP",
        computed_occupancy=740,
        reported_occupancy=0,
    )
    decision = run(snapshot(745, at=T0 + timedelta(minutes=5)), state)
    assert decision.state.status == "OK"
    assert decision.state.status_reason is None
    assert decision.close_alert_types == QUALITY_ALERT_TYPES


def test_an_entry_reading_does_not_clear_incertain() -> None:
    state = make_state(status="INCERTAIN", status_reason="SUDDEN_DROP", reported_occupancy=0)
    decision = run(entry(1, at=T0 + timedelta(minutes=5), reported=501), state)
    assert decision.state.status == "INCERTAIN"
    assert decision.close_alert_types == ()


def test_a_snapshot_does_not_clear_a_reason_it_does_not_own() -> None:
    state = make_state(status="INCERTAIN", status_reason="SENSOR_SILENT")
    decision = run(snapshot(500, at=T0 + timedelta(minutes=5)), state)
    assert (decision.state.status, decision.state.status_reason) == ("INCERTAIN", "SENSOR_SILENT")


# ----- unknown occupancy and bootstrap ----------------------------------------------------


def test_first_snapshot_bootstraps_the_baseline() -> None:
    decision = run(snapshot(180), awaiting_state())
    assert decision.state.computed_occupancy == 180
    assert decision.state.reported_occupancy == 180
    assert decision.state.status == "OK"


def test_entries_before_any_reading_are_recorded_but_not_counted() -> None:
    decision = run(entry(1), awaiting_state())
    assert decision.outcome is LedgerOutcome.APPLIED
    assert decision.history is True
    assert decision.state.computed_occupancy == 0
    assert decision.state.status == "INCERTAIN"


def test_null_snapshot_means_unknown_not_zero() -> None:
    decision = run(snapshot(None, at=T0 + timedelta(minutes=5)), make_state())
    assert decision.outcome is LedgerOutcome.APPLIED  # valid but flagged
    assert decision.state.status == "INCERTAIN"
    assert decision.state.status_reason == "SENSOR_REPORTED_UNKNOWN"
    assert decision.state.reported_occupancy is None
    # the next valid snapshot re-establishes the baseline
    after = run(snapshot(300, seq=2, at=T0 + timedelta(minutes=6)), decision.state)
    assert after.state.status == "OK" and after.state.computed_occupancy == 300


# ----- lateness, ordering, status events ---------------------------------------------------


def test_stale_event_is_quarantined_as_history_only() -> None:
    old = snapshot(500, at=NOW - timedelta(seconds=THRESHOLDS.stale_after_s + 1))
    decision = run(old, make_state())
    assert decision.reason == "STALE_EVENT"
    assert decision.outcome is LedgerOutcome.QUARANTINE
    assert decision.history is True
    assert decision.state == make_state()


def test_out_of_order_reading_is_stored_but_does_not_overwrite_a_newer_one() -> None:
    state = make_state(reported_at=T0 + timedelta(minutes=5))
    decision = run(snapshot(100, at=T0), state)
    assert decision.outcome is LedgerOutcome.APPLIED
    assert decision.state == state


def test_sensor_status_event_changes_no_occupancy_state() -> None:
    event = make_event(EventType.SENSOR_STATUS, sensor_status=SensorStatus.DEGRADED)
    decision = run(event, make_state())
    assert decision.outcome is LedgerOutcome.APPLIED
    assert decision.state == make_state()


# ----- ledger -> history gate (crash recovery) --------------------------------------------


def test_only_non_quarantined_or_stale_events_return_to_history_on_redelivery() -> None:
    assert ledger_to_history("APPLIED", None)
    assert ledger_to_history("ANOMALY", "SUDDEN_DROP")
    assert ledger_to_history("QUARANTINE", "STALE_EVENT")
    assert not ledger_to_history("QUARANTINE", "IMPOSSIBLE_COUNT")
