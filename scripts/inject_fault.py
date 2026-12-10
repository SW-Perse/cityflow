"""CLI for publishing demo faults beside the simulator and frozen event contract."""

import os
import sys
import time
from datetime import UTC, datetime
from pathlib import Path

import typer
from confluent_kafka import KafkaError, Message, Producer
from dotenv import load_dotenv

if __package__ in {None, ""}:
    sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from contracts.events import EventType, ParkingEvent
from contracts.parsing import build_event_id
from simulator.faults import (
    FaultType,
    craft_fault_payloads,
    silence_command,
)
from simulator.generator import load_reference_data

app = typer.Typer(no_args_is_help=True)
_INJECTION_SEQUENCE_BASE = 1 << 128
_FAULT_OPTION = typer.Option(None, "--type", help="Fault type to inject.")
_PARKING_OPTION = typer.Option(None, "--parking", help="Reference parking id.")
_SENSOR_OPTION = typer.Option(None, "--sensor", help="Active reference sensor id.")
_VALUE_OPTION = typer.Option(None, "--val", help="Reported occupancy for IMPOSSIBLE_COUNT.")
_COUNT_OPTION = typer.Option(
    1, "--count", min=1, help="Number of ENTRY events or DUPLICATE copies."
)
_DURATION_OPTION = typer.Option(1500, "--duration", min=1, help="Sensor silence duration.")
_LIST_OPTION = typer.Option(False, "--list", help="List reference parkings and sensors.")


def _delivery_callback(error: KafkaError | None, message: Message, errors: list[str]) -> None:
    if error is not None:
        errors.append(str(error))
        typer.echo(f"Kafka delivery failed on {message.topic()}: {error}", err=True)


@app.command()
def inject(
    fault: FaultType | None = _FAULT_OPTION,
    parking_id: str | None = _PARKING_OPTION,
    sensor_id: str | None = _SENSOR_OPTION,
    value: int | None = _VALUE_OPTION,
    count: int = _COUNT_OPTION,
    duration_s: int = _DURATION_OPTION,
    list_reference: bool = _LIST_OPTION,
) -> None:
    """Send crafted events to Kafka or a silence command to the running simulator."""
    parkings = load_reference_data()
    if list_reference:
        typer.echo("Reference parkings and active sensors:")
        for parking in parkings:
            sensors = ", ".join(sensor.sensor_id for sensor in parking.sensors)
            typer.echo(f"  {parking.parking_id} (capacity {parking.capacity}): {sensors}")
        typer.echo("Fault types: " + ", ".join(fault_type.value for fault_type in FaultType))
        return

    if fault is None:
        raise typer.BadParameter("Choose a fault with --type, or use --list", param_hint="--type")

    parking_by_id = {item.parking_id: item for item in parkings}
    parking_by_sensor = {
        sensor.sensor_id: parking for parking in parkings for sensor in parking.sensors
    }
    if sensor_id is not None and sensor_id not in parking_by_sensor:
        raise typer.BadParameter(f"Unknown active sensor id: {sensor_id}", param_hint="--sensor")
    if parking_id is not None and parking_id not in parking_by_id:
        raise typer.BadParameter(f"Unknown parking id: {parking_id}", param_hint="--parking")
    if sensor_id is not None:
        sensor_parking = parking_by_sensor[sensor_id]
        if parking_id is not None and sensor_parking.parking_id != parking_id:
            raise typer.BadParameter(
                f"Sensor {sensor_id} does not belong to {parking_id}",
                param_hint="--sensor",
            )
        parking = sensor_parking
    elif parking_id is not None:
        parking = parking_by_id[parking_id]
    else:
        raise typer.BadParameter("Provide --parking or an active --sensor", param_hint="--parking")

    selected_sensor = sensor_id or parking.sensors[0].sensor_id
    if fault == FaultType.IMPOSSIBLE_COUNT and value is None:
        raise typer.BadParameter("IMPOSSIBLE_COUNT requires --val", param_hint="--val")
    if value is not None and fault != FaultType.IMPOSSIBLE_COUNT:
        raise typer.BadParameter("--val is only used with IMPOSSIBLE_COUNT", param_hint="--val")
    if fault not in (FaultType.ENTRY, FaultType.DUPLICATE) and count != 1:
        raise typer.BadParameter(
            "--count is only used with ENTRY or DUPLICATE",
            param_hint="--count",
        )

    key: bytes | None = parking.parking_id.encode("utf-8")
    topic = "parking-events"
    if fault == FaultType.SENSOR_SILENCE:
        topic = "simulator-control"
        key = None
        payload = silence_command(selected_sensor, duration_s)
        messages = [payload]
    else:
        event_sequence = _INJECTION_SEQUENCE_BASE + time.time_ns()
        event = ParkingEvent(
            schema_version=1,
            event_id=build_event_id(selected_sensor, event_sequence),
            event_time=datetime.now(UTC),
            parking_id=parking.parking_id,
            sensor_id=selected_sensor,
            event_type=EventType.SNAPSHOT,
            reported_occupancy=round(parking.capacity * 0.25),
        )
        messages = craft_fault_payloads(
            event,
            fault,
            value=value,
            capacity=parking.capacity,
            count=count,
        )

    load_dotenv(".env.example", override=False)
    load_dotenv(".env", override=True)
    bootstrap_servers = os.getenv(
        "KAFKA_BOOTSTRAP_SERVERS", f"localhost:{os.getenv('KAFKA_HOST_PORT', '9092')}"
    )
    producer = Producer({"bootstrap.servers": bootstrap_servers})
    errors: list[str] = []
    for payload in messages:
        while True:
            try:
                producer.produce(
                    topic,
                    key=key,
                    value=payload,
                    callback=lambda error, message: _delivery_callback(error, message, errors),
                )
                break
            except BufferError:
                producer.poll(0.1)
        producer.poll(0)
    pending = producer.flush(10)
    if pending or errors:
        detail = "; ".join(errors) if errors else f"{pending} message(s) still pending"
        raise RuntimeError(f"Fault injection failed: {detail}")

    typer.echo(
        f"Injected {fault.value}: {len(messages)} message(s) to {topic} "
        f"for {parking.parking_id}/{selected_sensor}."
    )
    typer.echo(_expected_behavior(fault, count=count, value=value, duration_s=duration_s))


def _expected_behavior(
    fault: FaultType,
    *,
    count: int,
    value: int | None,
    duration_s: int,
) -> str:
    if fault == FaultType.ENTRY:
        return (
            f"Expect {count} +1 entry events; occupancy should rise by {count}, "
            "with a saturation alert only if the configured threshold is crossed."
        )
    if fault == FaultType.IMPOSSIBLE_COUNT:
        return (
            f"Expect reported occupancy {value} to be quarantined as IMPOSSIBLE_COUNT; "
            "the parking should become INCERTAIN and raise a critical alert."
        )
    if fault == FaultType.OVER_CAPACITY:
        return (
            "Expect the capacity + 1 snapshot to be quarantined; state should become "
            "INCERTAIN and a critical alert should be raised."
        )
    if fault == FaultType.SUDDEN_DROP:
        return (
            "Expect a high snapshot followed by zero one second later; CityFlow should flag "
            "a SUDDEN_DROP anomaly and show the occupancy as INCERTAIN, not empty."
        )
    if fault == FaultType.DUPLICATE:
        return (
            f"Expect {count} copies of one +1 entry with the same event_id; occupancy should "
            "rise by exactly 1, whatever the number of copies."
        )
    if fault == FaultType.SENSOR_SILENCE:
        return (
            f"Expect the running simulator to pause this sensor for {duration_s} seconds; "
            "freshness should degrade and eventually raise a sensor-silence alert."
        )
    if fault == FaultType.MALFORMED:
        return "Expect malformed JSON in the DLQ; the processor should continue running."
    if fault == FaultType.INVALID_SCHEMA:
        return "Expect the invalid event schema in the DLQ; the processor should continue running."
    if fault == FaultType.NEGATIVE_COUNT:
        return "Expect the negative occupancy snapshot to be quarantined as IMPOSSIBLE_COUNT."
    raise ValueError(f"No expected-behavior summary for fault type {fault.value}")


if __name__ == "__main__":
    app()
