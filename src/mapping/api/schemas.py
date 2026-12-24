from datetime import datetime
from typing import Literal

from pydantic import AwareDatetime, BaseModel, ConfigDict, Field, field_validator


class PositionIn(BaseModel):
    lat: float = Field(ge=-90, le=90)
    lng: float = Field(ge=-180, le=180)
    accuracy_m: float = Field(gt=0, le=1000)


class ObservationIn(BaseModel):
    # vehicle_id in the body is ignored. Identity comes from the client certificate.
    model_config = ConfigDict(extra="ignore")

    observation_id: str = Field(min_length=4, max_length=80)
    type: Literal["ROAD_CLOSURE", "POTHOLE", "OBSTACLE", "SIGN", "SPEED_LIMIT"]
    action: Literal["PRESENT", "ABSENT"]
    captured_at: AwareDatetime
    position: PositionIn
    heading_deg: float = Field(ge=0, le=360)
    detection_confidence: float = Field(ge=0, le=1)
    lane: int = Field(default=1, ge=1, le=8)

    @field_validator("heading_deg")
    @classmethod
    def normalise_heading(cls, value: float) -> float:
        if value == 360:
            return 0.0
        return value


class BatchIn(BaseModel):
    batch_id: str = Field(min_length=1, max_length=80)
    observations: list[dict] = Field(min_length=1, max_length=100)


def parse_observation(payload: dict) -> ObservationIn:
    return ObservationIn.model_validate(payload)


def observation_model(
    vehicle_id: str,
    item: ObservationIn,
    *,
    received_at: datetime,
    trace_id: str,
):
    from mapping.domain.models import Observation

    return Observation(
        observation_id=item.observation_id,
        vehicle_id=vehicle_id,
        type=item.type,
        action=item.action,
        captured_at=item.captured_at,
        received_at=received_at,
        lat=item.position.lat,
        lng=item.position.lng,
        accuracy_m=item.position.accuracy_m,
        heading_deg=item.heading_deg,
        detection_confidence=item.detection_confidence,
        lane=item.lane,
        trace_id=trace_id,
    )
