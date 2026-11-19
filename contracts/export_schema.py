"""Export the Pydantic v2 parking-event schema to a checked-in JSON file."""

import json
from pathlib import Path

from .events import ParkingEvent


def export_schema(destination: Path | None = None) -> Path:
    """Write the model JSON Schema and return its destination path."""
    output = destination or Path(__file__).with_name("parking_event.schema.json")
    output.write_bytes(
        (json.dumps(ParkingEvent.model_json_schema(), indent=2) + "\n").encode("utf-8")
    )
    return output


if __name__ == "__main__":
    print(export_schema())
