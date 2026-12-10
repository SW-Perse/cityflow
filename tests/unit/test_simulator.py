"""Unit tests for deterministic, contract-valid simulator output and fault payloads."""

import json
from datetime import UTC, datetime, timedelta

import pytest
from typer.testing import CliRunner

from contracts.dlq import ContractViolation, DLQReason
from contracts.events import EventType
from contracts.parsing import parse_event
from scripts.inject_fault import app as injector_app
from simulator.cli import app
from simulator.faults import (
    FaultType,
    craft_fault_payload,
    craft_fault_payloads,
    silence_command,
    transform_stream,
)
from simulator.generator import ParkingEventGenerator, load_reference_data

START_TIME = datetime(2026, 11, 30, 6, 0, tzinfo=UTC)


def make_generator(
    seed: int = 42, *, speedup: float = 1.0, parking_ids: set[str] | None = None
) -> ParkingEventGenerator:
    return ParkingEventGenerator(
        seed,
        START_TIME,
        speedup=speedup,
        parking_ids=parking_ids,
    )


def test_same_seed_and_clock_produce_identical_streams() -> None:
    first = list(make_generator().iter_events(1800))
    second = list(make_generator().iter_events(1800))

    assert [event.model_dump(mode="json") for event in first] == [
        event.model_dump(mode="json") for event in second
    ]


def test_generated_events_are_contract_valid_and_have_contiguous_sensor_sequences() -> None:
    events = list(make_generator().iter_events(3600))
    sequences: dict[str, list[int]] = {}

    for event in events:
        parsed = parse_event(
            json.dumps(event.model_dump(mode="json"), separators=(",", ":")).encode("utf-8")
        )
        sequences.setdefault(parsed.sensor_id, []).append(int(parsed.event_id.rsplit(":", 1)[1]))

    assert len({event.event_id for event in events}) == len(events)
    assert sequences
    for sensor_sequences in sequences.values():
        assert sensor_sequences == list(range(len(sensor_sequences)))


def test_true_occupancy_stays_inside_each_reference_capacity() -> None:
    generator = make_generator(seed=97)
    capacities = {parking.parking_id: parking.capacity for parking in load_reference_data()}

    for _ in generator.iter_events(6 * 60 * 60):
        assert all(
            0 <= occupancy <= capacities[parking_id]
            for parking_id, occupancy in generator.true_occupancy.items()
        )


def test_snapshots_match_true_occupancy_at_emission_time() -> None:
    generator = make_generator(seed=97)

    for _, events in generator.iter_steps(600):
        for event in events:
            if event.event_type == EventType.SNAPSHOT:
                assert event.reported_occupancy == generator.true_occupancy[event.parking_id]


def test_daily_curve_has_morning_and_evening_peaks() -> None:
    generator = make_generator()
    curve = generator.config.parking_curves["PERRACHE_01"]
    morning = START_TIME.replace(hour=8)
    evening = START_TIME.replace(hour=18)
    overnight = START_TIME.replace(hour=2)

    assert curve.target_pct(morning) > curve.target_pct(overnight)
    assert curve.target_pct(evening) > curve.target_pct(overnight)


def test_silenced_sensor_emits_no_events_until_its_simulated_deadline() -> None:
    generator = make_generator()
    generator.silence("GATE_A_02", duration_s=180)

    events = list(generator.iter_events(300))
    sensor_events = [event for event in events if event.sensor_id == "GATE_A_02"]
    assert sensor_events
    assert all(event.event_time >= START_TIME + timedelta(seconds=180) for event in sensor_events)


def test_speedup_changes_wall_clock_pacing_not_generated_events() -> None:
    normal = make_generator(speedup=1)
    fast = make_generator(speedup=10)

    assert normal.wall_tick_seconds == 10
    assert fast.wall_tick_seconds == 1
    assert [event.event_id for event in normal.iter_events(600)] == [
        event.event_id for event in fast.iter_events(600)
    ]


def test_dry_run_cli_is_repeatable_and_prints_json_lines() -> None:
    runner = CliRunner()
    arguments = ["run", "--dry-run", "--duration", "10", "--seed", "42"]

    first = runner.invoke(app, arguments)
    second = runner.invoke(app, arguments)

    assert first.exit_code == 0, first.output
    assert second.exit_code == 0, second.output
    assert first.output == second.output
    assert all(isinstance(json.loads(line), dict) for line in first.output.splitlines())


@pytest.mark.parametrize(
    ("fault", "value", "capacity", "expected_occupancy"),
    [
        (FaultType.IMPOSSIBLE_COUNT, 101, 100, 101),
        (FaultType.NEGATIVE_COUNT, None, 100, -1),
        (FaultType.OVER_CAPACITY, None, 100, 101),
    ],
)
def test_impossible_count_faults_remain_parseable_contract_events(
    fault: FaultType, value: int | None, capacity: int, expected_occupancy: int
) -> None:
    event = next(make_generator().iter_events(0))
    payload = craft_fault_payload(event, fault, value=value, capacity=capacity)

    assert parse_event(payload).reported_occupancy == expected_occupancy


@pytest.mark.parametrize(
    ("fault", "reason"),
    [
        (FaultType.INVALID_SCHEMA, DLQReason.INVALID_SCHEMA),
        (FaultType.MALFORMED, DLQReason.MALFORMED_JSON),
    ],
)
def test_invalid_fault_payloads_have_expected_contract_reasons(
    fault: FaultType, reason: DLQReason
) -> None:
    event = next(make_generator().iter_events(0))
    payload = craft_fault_payload(event, fault)

    with pytest.raises(ContractViolation) as caught:
        parse_event(payload)
    assert caught.value.reason == reason


def test_sudden_drop_fault_is_a_zero_occupancy_snapshot() -> None:
    event = next(make_generator().iter_events(0))
    payloads = transform_stream([event], FaultType.SUDDEN_DROP, capacity=100)
    original, high_snapshot, drop_snapshot = [json.loads(payload) for payload in payloads]

    assert original["event_id"] == event.event_id
    assert high_snapshot["event_type"] == EventType.SNAPSHOT
    assert high_snapshot["reported_occupancy"] == 90
    assert drop_snapshot["event_type"] == EventType.SNAPSHOT
    assert drop_snapshot["reported_occupancy"] == 0
    assert drop_snapshot["event_time"] > high_snapshot["event_time"]
    sensor_id, sequence = event.event_id.rsplit(":", 1)
    assert [original["event_id"], high_snapshot["event_id"], drop_snapshot["event_id"]] == [
        f"{sensor_id}:{int(sequence)}",
        f"{sensor_id}:{int(sequence) + 1}",
        f"{sensor_id}:{int(sequence) + 2}",
    ]


def test_duplicate_transform_resends_event_ids_without_rewriting_them() -> None:
    events = list(make_generator().iter_events(0))
    transformed = list(transform_stream(events, FaultType.DUPLICATE, duplicate_count=2))

    assert len(transformed) == len(events) + 2
    assert [json.loads(payload)["event_id"] for payload in transformed[-2:]] == [
        event.event_id for event in events[-2:]
    ]


def test_entry_fault_crafts_contract_valid_unique_events() -> None:
    event = next(make_generator().iter_events(0))
    payloads = craft_fault_payloads(event, FaultType.ENTRY, count=50)
    crafted = [parse_event(payload) for payload in payloads]
    sensor_id, sequence_text = event.event_id.rsplit(":", 1)
    sequence = int(sequence_text)

    assert len(crafted) == 50
    assert all(item.event_type == EventType.ENTRY and item.vehicle_delta == 1 for item in crafted)
    assert [item.event_id for item in crafted] == [
        f"{sensor_id}:{sequence + offset}" for offset in range(50)
    ]


def test_duplicate_fault_crafts_requested_copies_with_one_event_id() -> None:
    event = next(make_generator().iter_events(0))
    payloads = craft_fault_payloads(event, FaultType.DUPLICATE, count=20)

    assert len(payloads) == 20
    assert len(set(payloads)) == 1
    assert len({parse_event(payload).event_id for payload in payloads}) == 1


def test_fault_injector_list_is_reference_only() -> None:
    result = CliRunner().invoke(injector_app, ["--list"])

    assert result.exit_code == 0, result.output
    assert "PERRACHE_01" in result.output
    assert "GATE_A_02" in result.output
    assert "SENSOR_SILENCE" in result.output


@pytest.mark.parametrize(
    "arguments",
    [
        ["--parking", "UNKNOWN", "--type", "MALFORMED"],
        ["--parking", "PERRACHE_01", "--sensor", "GATE_B_01", "--type", "MALFORMED"],
        ["--parking", "PERRACHE_01", "--type", "IMPOSSIBLE_COUNT"],
    ],
)
def test_fault_injector_rejects_invalid_reference_or_missing_fault_arguments(
    arguments: list[str],
) -> None:
    result = CliRunner().invoke(injector_app, arguments)

    assert result.exit_code == 2


def test_fault_injector_publishes_entry_batch_with_reserved_ids(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    published: list[tuple[str, bytes | None, bytes]] = []

    class RecordingProducer:
        def __init__(self, _config: dict[str, str]) -> None:
            pass

        def produce(
            self,
            topic: str,
            *,
            key: bytes | None,
            value: bytes,
            callback: object,
        ) -> None:
            published.append((topic, key, value))

        def poll(self, _timeout: float) -> None:
            pass

        def flush(self, _timeout: int) -> int:
            return 0

    monkeypatch.setattr("scripts.inject_fault.Producer", RecordingProducer)
    result = CliRunner().invoke(
        injector_app,
        ["--parking", "PERRACHE_01", "--type", "ENTRY", "--count", "3"],
    )
    events = [parse_event(payload) for _, _, payload in published]

    assert result.exit_code == 0, result.output
    assert len(published) == 3
    assert {topic for topic, _, _ in published} == {"parking-events"}
    assert {key for _, key, _ in published} == {b"PERRACHE_01"}
    assert all(int(event.event_id.rsplit(":", 1)[1]) >= 2**128 for event in events)
    assert all(event.event_type == EventType.ENTRY for event in events)
    assert "occupancy should rise by 3" in result.output


def test_fault_injector_sends_silence_control_to_its_topic(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    published: list[tuple[str, bytes | None, bytes]] = []

    class RecordingProducer:
        def __init__(self, _config: dict[str, str]) -> None:
            pass

        def produce(
            self,
            topic: str,
            *,
            key: bytes | None,
            value: bytes,
            callback: object,
        ) -> None:
            published.append((topic, key, value))

        def poll(self, _timeout: float) -> None:
            pass

        def flush(self, _timeout: int) -> int:
            return 0

    monkeypatch.setattr("scripts.inject_fault.Producer", RecordingProducer)
    result = CliRunner().invoke(
        injector_app,
        ["--sensor", "GATE_A_02", "--type", "SENSOR_SILENCE", "--duration", "1500"],
    )

    assert result.exit_code == 0, result.output
    assert published == [
        (
            "simulator-control",
            None,
            b'{"command":"silence","sensor_id":"GATE_A_02","duration_s":1500}',
        )
    ]
    assert "freshness should degrade" in result.output


def test_silence_control_command_has_contract_shape() -> None:
    assert json.loads(silence_command("GATE_A_02", 1500)) == {
        "command": "silence",
        "sensor_id": "GATE_A_02",
        "duration_s": 1500,
    }


def test_selected_parkings_filter_generated_reference_data() -> None:
    events = list(make_generator(parking_ids={"BELLECOUR_01"}).iter_events(0))

    assert events
    assert {event.parking_id for event in events} == {"BELLECOUR_01"}
