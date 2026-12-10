"""Pure seeded event generation, using reference CSVs and the frozen contract."""

import csv
import math
import random
from collections.abc import Iterator
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import yaml

from contracts.events import EventType, ParkingEvent, SensorStatus
from contracts.parsing import build_event_id

_PROJECT_ROOT = Path(__file__).resolve().parent.parent


@dataclass(frozen=True)
class Sensor:
    sensor_id: str
    parking_id: str


@dataclass(frozen=True)
class Parking:
    parking_id: str
    capacity: int
    sensors: tuple[Sensor, ...]


@dataclass(frozen=True)
class DailyCurve:
    baseline_pct: float
    morning_peak_pct: float
    evening_peak_pct: float
    morning_peak_hour: float
    evening_peak_hour: float
    peak_width_hours: float

    def target_pct(self, event_time: datetime) -> float:
        hour = event_time.hour + event_time.minute / 60 + event_time.second / 3600
        width_squared = self.peak_width_hours**2
        morning = (self.morning_peak_pct - self.baseline_pct) * math.exp(
            -((hour - self.morning_peak_hour) ** 2) / (2 * width_squared)
        )
        evening = (self.evening_peak_pct - self.baseline_pct) * math.exp(
            -((hour - self.evening_peak_hour) ** 2) / (2 * width_squared)
        )
        return min(1.0, max(0.0, self.baseline_pct + morning + evening))


@dataclass(frozen=True)
class SimulationConfig:
    tick_seconds: int
    snapshot_interval_seconds: int
    status_probability_per_hour: float
    initial_occupancy_pct: float
    arrivals_per_minute: float
    departures_per_minute: float
    occupancy_adjustment_minutes: float
    degraded_status_probability: float
    parking_curves: dict[str, DailyCurve]


def _number(
    values: dict[str, Any], key: str, *, minimum: float | None = None, maximum: float | None = None
) -> float:
    value = values.get(key)
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        raise ValueError(f"Simulator config value {key!r} must be a number")
    number = float(value)
    if not math.isfinite(number):
        raise ValueError(f"Simulator config value {key!r} must be finite")
    if minimum is not None and number < minimum:
        raise ValueError(f"Simulator config value {key!r} must be at least {minimum}")
    if maximum is not None and number > maximum:
        raise ValueError(f"Simulator config value {key!r} must be at most {maximum}")
    return number


def _positive_integer(values: dict[str, Any], key: str) -> int:
    value = values.get(key)
    if type(value) is not int or value < 1:
        raise ValueError(f"Simulator config value {key!r} must be a positive integer")
    return value


def load_config(path: Path | None = None) -> SimulationConfig:
    """Load and validate event-rate and daily-curve parameters from YAML."""
    config_path = path or Path(__file__).with_name("config.yaml")
    with config_path.open(encoding="utf-8") as file:
        document = yaml.safe_load(file)
    if not isinstance(document, dict):
        raise ValueError(f"Simulator config {config_path} must contain a YAML mapping")

    simulation = document.get("simulation")
    parking_values = document.get("parkings")
    if not isinstance(simulation, dict) or not isinstance(parking_values, dict):
        raise ValueError("Simulator config requires 'simulation' and 'parkings' mappings")

    tick_seconds = _positive_integer(simulation, "tick_seconds")
    snapshot_interval_seconds = _positive_integer(simulation, "snapshot_interval_seconds")
    curves: dict[str, DailyCurve] = {}
    curve_fields = (
        "baseline_pct",
        "morning_peak_pct",
        "evening_peak_pct",
        "morning_peak_hour",
        "evening_peak_hour",
        "peak_width_hours",
    )
    for parking_id, values in parking_values.items():
        if not isinstance(parking_id, str) or not isinstance(values, dict):
            raise ValueError("Each parking curve must be a named YAML mapping")
        pct_values = {key: _number(values, key, minimum=0, maximum=1) for key in curve_fields[:3]}
        curves[parking_id] = DailyCurve(
            **pct_values,
            morning_peak_hour=_number(values, "morning_peak_hour", minimum=0, maximum=24),
            evening_peak_hour=_number(values, "evening_peak_hour", minimum=0, maximum=24),
            peak_width_hours=_number(values, "peak_width_hours", minimum=0.01),
        )

    return SimulationConfig(
        tick_seconds=tick_seconds,
        snapshot_interval_seconds=snapshot_interval_seconds,
        status_probability_per_hour=_number(simulation, "status_probability_per_hour", minimum=0),
        initial_occupancy_pct=_number(simulation, "initial_occupancy_pct", minimum=0, maximum=1),
        arrivals_per_minute=_number(simulation, "arrivals_per_minute", minimum=0),
        departures_per_minute=_number(simulation, "departures_per_minute", minimum=0),
        occupancy_adjustment_minutes=_number(
            simulation, "occupancy_adjustment_minutes", minimum=0.01
        ),
        degraded_status_probability=_number(
            simulation, "degraded_status_probability", minimum=0, maximum=1
        ),
        parking_curves=curves,
    )


def load_reference_data(reference_dir: Path | None = None) -> tuple[Parking, ...]:
    """Load active sensors and parking capacities from the checked-in reference CSVs."""
    data_dir = reference_dir or _PROJECT_ROOT / "data" / "reference"
    parking_path = data_dir / "parkings.csv"
    sensor_path = data_dir / "sensors.csv"

    with parking_path.open(newline="", encoding="utf-8") as file:
        parking_rows = list(csv.DictReader(file))
    with sensor_path.open(newline="", encoding="utf-8") as file:
        sensor_rows = list(csv.DictReader(file))

    sensors_by_parking: dict[str, list[Sensor]] = {}
    for row in sensor_rows:
        if row.get("active", "").strip().lower() in {"true", "1", "yes"}:
            sensor = Sensor(row["sensor_id"], row["parking_id"])
            sensors_by_parking.setdefault(sensor.parking_id, []).append(sensor)

    parkings: list[Parking] = []
    for row in parking_rows:
        parking_id = row["parking_id"]
        sensors = tuple(sensors_by_parking.get(parking_id, []))
        if not sensors:
            raise ValueError(f"Parking {parking_id!r} has no active sensors in {sensor_path}")
        parkings.append(Parking(parking_id, int(row["capacity"]), sensors))
    return tuple(parkings)


class ParkingEventGenerator:
    """Generate deterministic contract events without Kafka or wall-clock sleeps."""

    def __init__(
        self,
        seed: int,
        start_time: datetime,
        *,
        speedup: float = 1.0,
        parking_ids: set[str] | None = None,
        config_path: Path | None = None,
        reference_dir: Path | None = None,
    ) -> None:
        if start_time.tzinfo is None or start_time.utcoffset() is None:
            raise ValueError("start_time must be timezone-aware")
        if not math.isfinite(speedup) or speedup <= 0:
            raise ValueError("speedup must be a positive finite number")

        self.config = load_config(config_path)
        self.speedup = speedup
        self.current_time = start_time.astimezone(UTC)
        self.elapsed_seconds = 0
        self.rng = random.Random(seed)
        available = load_reference_data(reference_dir)
        if parking_ids is not None:
            unknown = parking_ids.difference(parking.parking_id for parking in available)
            if unknown:
                raise ValueError(f"Unknown parking ids: {', '.join(sorted(unknown))}")
            available = tuple(p for p in available if p.parking_id in parking_ids)
        if not available:
            raise ValueError("At least one parking must be selected")
        missing_curves = {parking.parking_id for parking in available}.difference(
            self.config.parking_curves
        )
        if missing_curves:
            raise ValueError(f"Missing daily curves: {', '.join(sorted(missing_curves))}")

        self.parkings = available
        self._sensor_by_id = {
            sensor.sensor_id: sensor for parking in available for sensor in parking.sensors
        }
        self._occupancy = {
            parking.parking_id: min(
                parking.capacity,
                round(parking.capacity * self.config.initial_occupancy_pct),
            )
            for parking in available
        }
        self._sequences = {sensor_id: 0 for sensor_id in self._sensor_by_id}
        self._sensor_cursors = {parking.parking_id: 0 for parking in available}
        self._silence_until: dict[str, datetime] = {}
        self._next_snapshot_at = self.config.snapshot_interval_seconds

    @property
    def true_occupancy(self) -> dict[str, int]:
        """Return a copy so callers cannot mutate the simulator's internal state."""
        return self._occupancy.copy()

    @property
    def wall_tick_seconds(self) -> float:
        return self.config.tick_seconds / self.speedup

    def silence(self, sensor_id: str, duration_s: int) -> None:
        if sensor_id not in self._sensor_by_id:
            raise ValueError(f"Unknown sensor id: {sensor_id}")
        if duration_s <= 0:
            raise ValueError("duration_s must be greater than zero")
        self._silence_until[sensor_id] = self.current_time + timedelta(seconds=duration_s)

    def resume(self, sensor_id: str) -> None:
        if sensor_id not in self._sensor_by_id:
            raise ValueError(f"Unknown sensor id: {sensor_id}")
        self._silence_until.pop(sensor_id, None)

    def is_silenced(self, sensor_id: str) -> bool:
        until = self._silence_until.get(sensor_id)
        return until is not None and self.current_time < until

    def iter_steps(self, duration_s: int) -> Iterator[tuple[datetime, list[ParkingEvent]]]:
        """Yield initial snapshots and then one batch per simulated clock step."""
        if duration_s < 0:
            raise ValueError("duration_s must not be negative")
        yield self.current_time, self._snapshot_events()
        while self.elapsed_seconds < duration_s:
            step_seconds = min(self.config.tick_seconds, duration_s - self.elapsed_seconds)
            self.elapsed_seconds += step_seconds
            self.current_time += timedelta(seconds=step_seconds)
            yield self.current_time, self._step(step_seconds)

    def iter_events(self, duration_s: int) -> Iterator[ParkingEvent]:
        for _, events in self.iter_steps(duration_s):
            yield from events

    def _step(self, step_seconds: int) -> list[ParkingEvent]:
        events: list[ParkingEvent] = []
        for parking in self.parkings:
            self._update_parking(parking, step_seconds, events)

        if self.elapsed_seconds >= self._next_snapshot_at:
            events.extend(self._snapshot_events())
            while self.elapsed_seconds >= self._next_snapshot_at:
                self._next_snapshot_at += self.config.snapshot_interval_seconds

        events.extend(self._status_events(step_seconds))
        return events

    def _update_parking(
        self, parking: Parking, step_seconds: int, events: list[ParkingEvent]
    ) -> None:
        curve = self.config.parking_curves[parking.parking_id]
        target = curve.target_pct(self.current_time) * parking.capacity
        gap = target - self._occupancy[parking.parking_id]
        entry_rate = (
            self.config.arrivals_per_minute + max(gap, 0) / self.config.occupancy_adjustment_minutes
        )
        exit_rate = (
            self.config.departures_per_minute
            + max(-gap, 0) / self.config.occupancy_adjustment_minutes
        )
        time_fraction = step_seconds / 60
        entries = self._poisson(entry_rate * time_fraction)
        exits = self._poisson(exit_rate * time_fraction)

        for _ in range(entries):
            if self._occupancy[parking.parking_id] >= parking.capacity:
                break
            sensor = self._next_active_sensor(parking)
            if sensor is None:
                break
            self._occupancy[parking.parking_id] += 1
            events.append(
                self._new_event(
                    sensor,
                    EventType.ENTRY,
                    vehicle_delta=1,
                    reported_occupancy=self._occupancy[parking.parking_id],
                )
            )

        for _ in range(exits):
            if self._occupancy[parking.parking_id] <= 0:
                break
            sensor = self._next_active_sensor(parking)
            if sensor is None:
                break
            self._occupancy[parking.parking_id] -= 1
            events.append(
                self._new_event(
                    sensor,
                    EventType.EXIT,
                    vehicle_delta=-1,
                    reported_occupancy=self._occupancy[parking.parking_id],
                )
            )

    def _snapshot_events(self) -> list[ParkingEvent]:
        events: list[ParkingEvent] = []
        for parking in self.parkings:
            for sensor in parking.sensors:
                if not self.is_silenced(sensor.sensor_id):
                    events.append(
                        self._new_event(
                            sensor,
                            EventType.SNAPSHOT,
                            reported_occupancy=self._occupancy[parking.parking_id],
                        )
                    )
        return events

    def _status_events(self, step_seconds: int) -> list[ParkingEvent]:
        probability = 1 - math.exp(-self.config.status_probability_per_hour * step_seconds / 3600)
        events: list[ParkingEvent] = []
        for sensor in self._sensor_by_id.values():
            if self.is_silenced(sensor.sensor_id) or self.rng.random() >= probability:
                continue
            status = (
                SensorStatus.DEGRADED
                if self.rng.random() < self.config.degraded_status_probability
                else SensorStatus.OK
            )
            events.append(self._new_event(sensor, EventType.SENSOR_STATUS, sensor_status=status))
        return events

    def _next_active_sensor(self, parking: Parking) -> Sensor | None:
        active = [sensor for sensor in parking.sensors if not self.is_silenced(sensor.sensor_id)]
        if not active:
            return None
        cursor = self._sensor_cursors[parking.parking_id] % len(active)
        self._sensor_cursors[parking.parking_id] += 1
        return active[cursor]

    def _new_event(
        self,
        sensor: Sensor,
        event_type: EventType,
        *,
        vehicle_delta: int | None = None,
        reported_occupancy: int | None = None,
        sensor_status: SensorStatus | None = None,
    ) -> ParkingEvent:
        sequence = self._sequences[sensor.sensor_id]
        self._sequences[sensor.sensor_id] += 1
        return ParkingEvent(
            schema_version=1,
            event_id=build_event_id(sensor.sensor_id, sequence),
            event_time=self.current_time,
            parking_id=sensor.parking_id,
            sensor_id=sensor.sensor_id,
            event_type=event_type,
            vehicle_delta=vehicle_delta,
            reported_occupancy=reported_occupancy,
            sensor_status=sensor_status,
        )

    def _poisson(self, mean: float) -> int:
        if mean <= 0:
            return 0
        threshold = math.exp(-mean)
        product = 1.0
        count = 0
        while product > threshold:
            count += 1
            product *= self.rng.random()
        return count - 1
