"""Typer commands for running the simulator and viewing its configuration."""

import os
from datetime import UTC, datetime, timedelta
from pathlib import Path

import typer
from dotenv import load_dotenv

from .generator import ParkingEventGenerator
from .producer import run_simulation

app = typer.Typer(no_args_is_help=True)
_DEFAULT_CONFIG = Path(__file__).with_name("config.yaml")
_CONFIG_OPTION = typer.Option(_DEFAULT_CONFIG, help="Simulator YAML configuration.")


def _bootstrap_servers() -> str:
    load_dotenv(".env.example", override=False)
    load_dotenv(".env", override=True)
    return os.getenv("KAFKA_BOOTSTRAP_SERVERS", f"localhost:{os.getenv('KAFKA_HOST_PORT', '9092')}")


@app.callback()
def _main() -> None:
    """Run seeded parking-event simulation commands."""


def _parse_start_time(
    value: str | None, *, live: bool = False, duration: int = 0, speedup: float = 1.0
) -> datetime:
    if value is None:
        now = datetime.now(UTC).replace(microsecond=0)
        if not live:
            # Dry runs stay reproducible: same seed, same day, same output.
            return now.replace(hour=6, minute=0, second=0)
        # Live runs are anchored to the wall clock, like real sensors and the fault injector.
        # With a speedup the clock starts in the past so it reaches "now" exactly when the run
        # ends and never produces events from the future (the processor rejects those).
        return now - timedelta(seconds=duration * (1 - 1 / speedup))
    normalized = value[:-1] + "+00:00" if value.endswith(("Z", "z")) else value
    try:
        result = datetime.fromisoformat(normalized)
    except ValueError as error:
        raise typer.BadParameter("must be an ISO-8601 datetime with a timezone") from error
    if result.tzinfo is None or result.utcoffset() is None:
        raise typer.BadParameter("must include timezone information (for example, end with Z)")
    return result.astimezone(UTC)


@app.command()
def run(
    rate: float = typer.Option(5.0, min=0.01, help="Maximum event throughput per second."),
    speedup: float = typer.Option(1.0, min=0.01, help="Simulated time divided by wall time."),
    seed: int = typer.Option(42, help="Seed for deterministic random generation."),
    duration: int = typer.Option(300, min=0, help="Simulated duration in seconds."),
    dry_run: bool = typer.Option(False, help="Print JSON lines without connecting to Kafka."),
    parkings: str | None = typer.Option(
        None, help="Comma-separated parking ids; default is every reference parking."
    ),
    start_time: str | None = typer.Option(
        None,
        help=(
            "ISO-8601 timezone-aware start time. Default: now when publishing to Kafka "
            "(aligned with the wall clock), today at 06:00 UTC for --dry-run."
        ),
    ),
    config: Path = _CONFIG_OPTION,
) -> None:
    """Generate parking events and publish them unless --dry-run is set."""
    selected_parkings = (
        {parking.strip() for parking in parkings.split(",") if parking.strip()}
        if parkings
        else None
    )
    generator = ParkingEventGenerator(
        seed,
        _parse_start_time(start_time, live=not dry_run, duration=duration, speedup=speedup),
        speedup=speedup,
        parking_ids=selected_parkings,
        config_path=config,
    )
    run_simulation(
        generator,
        duration_s=duration,
        rate=rate,
        dry_run=dry_run,
        bootstrap_servers=_bootstrap_servers(),
    )


def main() -> None:
    app()
