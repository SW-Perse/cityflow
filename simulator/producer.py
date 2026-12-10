"""Kafka publishing shell for the pure parking-event generator."""

import json
import math
import sys
import time

import structlog
from confluent_kafka import Consumer, KafkaError, Message, Producer

from .generator import ParkingEventGenerator

_logger = structlog.get_logger(__name__)


def _poll_control(consumer: Consumer, generator: ParkingEventGenerator) -> None:
    message = consumer.poll(0)
    if message is None:
        return
    if message.error() is not None:
        _logger.error("simulator_control_read_failed", error=str(message.error()))
        return
    try:
        command = json.loads(message.value())
    except (json.JSONDecodeError, UnicodeDecodeError, TypeError) as error:
        _logger.error("simulator_control_invalid_json", error=str(error))
        return
    if not isinstance(command, dict):
        _logger.error("simulator_control_invalid_command", detail="command must be an object")
        return

    action = command.get("command")
    sensor_id = command.get("sensor_id")
    if not isinstance(sensor_id, str):
        _logger.error("simulator_control_invalid_command", detail="sensor_id must be a string")
        return
    try:
        if action == "silence":
            duration_s = command.get("duration_s")
            if type(duration_s) is not int:
                raise ValueError("duration_s must be an integer")
            generator.silence(sensor_id, duration_s)
        elif action == "resume":
            generator.resume(sensor_id)
        else:
            raise ValueError(f"Unknown simulator control command: {action}")
    except ValueError as error:
        _logger.error("simulator_control_rejected", sensor_id=sensor_id, error=str(error))
        return
    _logger.info("simulator_control_applied", command=action, sensor_id=sensor_id)


def _wait_until(
    deadline: float,
    consumer: Consumer,
    generator: ParkingEventGenerator,
) -> None:
    while True:
        _poll_control(consumer, generator)
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            return
        time.sleep(min(remaining, 0.1))


def _publish(
    producer: Producer,
    consumer: Consumer,
    generator: ParkingEventGenerator,
    event_bytes: bytes,
    parking_id: str,
    *,
    next_message_at: float,
    interval: float,
    delivery_errors: list[str],
) -> float:
    while True:
        _poll_control(consumer, generator)
        wait_s = next_message_at - time.monotonic()
        if wait_s <= 0:
            break
        time.sleep(min(wait_s, 0.1))
    while True:
        try:
            producer.produce(
                "parking-events",
                key=parking_id.encode("utf-8"),
                value=event_bytes,
                callback=lambda error, message: _delivery_callback(error, message, delivery_errors),
            )
            break
        except BufferError:
            producer.poll(0.1)
            _poll_control(consumer, generator)
    producer.poll(0)
    return max(next_message_at, time.monotonic()) + interval


def _delivery_callback(
    error: KafkaError | None, message: Message, delivery_errors: list[str]
) -> None:
    if error is not None:
        delivery_errors.append(str(error))
        _logger.error(
            "parking_event_delivery_failed",
            topic=message.topic(),
            partition=message.partition(),
            error=str(error),
        )
        return
    _logger.debug(
        "parking_event_delivered",
        topic=message.topic(),
        partition=message.partition(),
        offset=message.offset(),
    )


def run_simulation(
    generator: ParkingEventGenerator,
    *,
    duration_s: int,
    rate: float,
    dry_run: bool,
    bootstrap_servers: str,
) -> None:
    """Run the generator, printing JSON or publishing keyed Kafka records."""
    if not math.isfinite(rate) or rate <= 0:
        raise ValueError("rate must be a positive finite number")
    if dry_run:
        for _, events in generator.iter_steps(duration_s):
            for event in events:
                sys.stdout.write(
                    json.dumps(event.model_dump(mode="json"), separators=(",", ":")) + "\n"
                )
        return

    producer = Producer({"bootstrap.servers": bootstrap_servers})
    consumer = Consumer(
        {
            "bootstrap.servers": bootstrap_servers,
            "group.id": "cityflow-simulator-control",
            "auto.offset.reset": "latest",
            "enable.auto.commit": True,
        }
    )
    consumer.subscribe(["simulator-control"])
    delivery_errors: list[str] = []
    interval = 1 / (rate * generator.speedup)
    next_message_at = time.monotonic()
    next_step_at = next_message_at
    first_step = True
    try:
        for _, events in generator.iter_steps(duration_s):
            if not first_step:
                next_step_at += generator.wall_tick_seconds
                _wait_until(next_step_at, consumer, generator)
            first_step = False
            for event in events:
                encoded = json.dumps(event.model_dump(mode="json"), separators=(",", ":")).encode(
                    "utf-8"
                )
                next_message_at = _publish(
                    producer,
                    consumer,
                    generator,
                    encoded,
                    event.parking_id,
                    next_message_at=next_message_at,
                    interval=interval,
                    delivery_errors=delivery_errors,
                )
    except KeyboardInterrupt:
        _logger.info("simulator_interrupted")
    finally:
        pending = producer.flush(10)
        consumer.close()
    if pending:
        delivery_errors.append(f"{pending} message(s) were not delivered before timeout")
    if delivery_errors:
        raise RuntimeError("; ".join(delivery_errors))
