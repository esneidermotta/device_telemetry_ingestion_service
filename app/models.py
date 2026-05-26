from datetime import datetime
from enum import StrEnum
from typing import Annotated
from uuid import UUID

from pydantic import BaseModel, ConfigDict, Field


class DeviceEventKind(StrEnum):
    temperature = "temperature"
    vibration = "vibration"
    pressure = "pressure"
    power = "power"
    status = "status"


class SensorReading(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True)

    name: Annotated[str, Field(min_length=1, max_length=64)]
    value: float
    unit: Annotated[str, Field(min_length=1, max_length=16)]
    quality: Annotated[float, Field(ge=0.0, le=1.0)]


class DeviceEvent(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True)

    device_id: Annotated[str, Field(min_length=3, max_length=96)]
    site_id: Annotated[str, Field(min_length=3, max_length=96)]
    event_id: UUID
    source_timestamp: datetime
    sequence: Annotated[int, Field(ge=0)]
    kind: DeviceEventKind
    readings: Annotated[list[SensorReading], Field(min_length=1, max_length=256)]


class AcceptedResponse(BaseModel):
    status: str
    event_id: UUID
    queue_depth: int


class RejectedResponse(BaseModel):
    status: str
    reason: str
