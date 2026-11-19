"""Pydantic v2 models for the frozen parking-event contract v1."""

from datetime import UTC, datetime
from enum import StrEnum
from typing import Literal

from pydantic import BaseModel, ConfigDict, Field, StrictInt, field_validator, model_validator


EVENT_ID_PATTERN = r"^[A-Z0-9_]+:(0|[1-9][0-9]*)$"


class EventType(StrEnum):
    ENTRY = "ENTRY"
    EXIT = "EXIT"
    SNAPSHOT = "SNAPSHOT"
    SENSOR_STATUS = "SENSOR_STATUS"


class SensorStatus(StrEnum):
    OK = "OK"
    DEGRADED = "DEGRADED"
    OFFLINE = "OFFLINE"


class ParkingEvent(BaseModel):
    model_config = ConfigDict(extra="forbid")

    schema_version: Literal[1]
    event_id: str = Field(pattern=EVENT_ID_PATTERN)
    event_time: datetime
    parking_id: str = Field(min_length=1)
    sensor_id: str = Field(pattern=r"^[A-Z0-9_]+$")
    event_type: EventType
    vehicle_delta: StrictInt | None = None
    reported_occupancy: StrictInt | None = None
    sensor_status: SensorStatus | None = None

    @field_validator("event_time")
    @classmethod
    def normalize_event_time(cls, value: datetime) -> datetime:
        if value.tzinfo is None or value.utcoffset() is None:
            raise ValueError("event_time must be timezone-aware")
        return value.astimezone(UTC)

    @model_validator(mode="after")
    def validate_event_rules(self) -> "ParkingEvent":
        sensor_part = self.event_id.rsplit(":", 1)[0]
        if sensor_part != self.sensor_id:
            raise ValueError("event_id sensor part must equal sensor_id")

        if self.event_type == EventType.ENTRY:
            if self.vehicle_delta is None or self.vehicle_delta <= 0:
                raise ValueError("ENTRY requires vehicle_delta > 0")
        elif self.event_type == EventType.EXIT:
            if self.vehicle_delta is None or self.vehicle_delta >= 0:
                raise ValueError("EXIT requires vehicle_delta < 0")
        elif self.event_type == EventType.SNAPSHOT:
            if "reported_occupancy" not in self.model_fields_set:
                raise ValueError("SNAPSHOT requires reported_occupancy")
        elif self.event_type == EventType.SENSOR_STATUS:
            if "sensor_status" not in self.model_fields_set or self.sensor_status is None:
                raise ValueError("SENSOR_STATUS requires sensor_status")

        return self
