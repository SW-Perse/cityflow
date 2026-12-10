"""Export the Pydantic v2 parking-event schema to a checked-in JSON file."""

import argparse
import json
import tempfile
from pathlib import Path

from .events import ParkingEvent


def export_schema(destination: Path | None = None) -> Path:
    """Write the model JSON Schema and return its destination path."""
    output = destination or Path(__file__).with_name("parking_event.schema.json")
    output.write_bytes(
        (json.dumps(ParkingEvent.model_json_schema(), indent=2) + "\n").encode("utf-8")
    )
    return output


def check_schema(destination: Path | None = None) -> bool:
    """Return whether the committed schema matches a fresh model export."""
    committed = destination or Path(__file__).with_name("parking_event.schema.json")
    with tempfile.TemporaryDirectory() as temporary_directory:
        generated = export_schema(Path(temporary_directory) / committed.name)
        return committed.read_bytes() == generated.read_bytes()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--check",
        action="store_true",
        help="fail if the committed schema differs from a fresh export",
    )
    arguments = parser.parse_args()
    if arguments.check:
        if not check_schema():
            raise SystemExit(
                "Committed schema is stale; run `make contract-schema` and commit the result."
            )
        print("Committed schema is up to date.")
    else:
        print(export_schema())
