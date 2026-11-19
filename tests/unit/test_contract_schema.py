"""Tests for the committed JSON Schema representation of the event contract."""

import json
from pathlib import Path

from contracts.events import ParkingEvent


def committed_schema() -> dict[str, object]:
    path = Path(__file__).resolve().parents[2] / "contracts" / "parking_event.schema.json"
    return json.loads(path.read_text(encoding="utf-8"))


def test_committed_schema_matches_model_schema() -> None:
    assert committed_schema() == ParkingEvent.model_json_schema()


def test_identifier_patterns_are_anchored() -> None:
    properties = committed_schema()["properties"]
    assert properties["event_id"]["pattern"].startswith("^")
    assert properties["event_id"]["pattern"].endswith("$")
    assert properties["sensor_id"]["pattern"].startswith("^")
    assert properties["sensor_id"]["pattern"].endswith("$")
