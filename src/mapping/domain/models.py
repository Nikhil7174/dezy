from dataclasses import dataclass
from datetime import datetime


OPEN_STATES = ("CANDIDATE", "ACTIVE", "DISPUTED")
TERMINAL_STATES = ("RETIRED", "EXPIRED")


@dataclass
class Observation:
    observation_id: str
    vehicle_id: str
    type: str
    action: str
    captured_at: datetime
    received_at: datetime
    lat: float
    lng: float
    accuracy_m: float
    heading_deg: float
    detection_confidence: float
    lane: int
    trace_id: str


@dataclass(frozen=True)
class Match:
    segment_id: str
    offset_m: float
    lat: float
    lng: float
    direction: str
    distance_m: float
    gps_factor: float


@dataclass(frozen=True)
class MatchedObservation:
    observation: Observation
    match: Match


@dataclass
class Feature:
    feature_id: str
    segment_id: str
    offset_m: float
    direction: str
    lane: int
    type: str
    kind: str
    state: str
    confidence: float
    score: float
    support_count: int
    oppose_count: int
    version: int
    h3_cells: tuple[str, ...]
    lat: float
    lng: float
    expires_at: datetime | None
    created_at: datetime
    updated_at: datetime


@dataclass(frozen=True)
class Evidence:
    vehicle_id: str
    observation_id: str
    feature_id: str | None
    polarity: str
    reliability: float
    gps_factor: float
    captured_at: datetime
    received_at: datetime
    lat: float
    lng: float
    applied: bool
    trace_id: str


@dataclass(frozen=True)
class Score:
    score: float
    confidence: float
    support_count: int
    oppose_count: int
    evidence_ids: tuple[str, ...]


def feature_snapshot(feature: Feature) -> dict:
    return {
        "feature_id": feature.feature_id,
        "segment_id": feature.segment_id,
        "offset_m": round(feature.offset_m, 2),
        "direction": feature.direction,
        "lane": feature.lane,
        "type": feature.type,
        "kind": feature.kind,
        "state": feature.state,
        "confidence": round(feature.confidence, 4),
        "score": round(feature.score, 4),
        "support_count": feature.support_count,
        "oppose_count": feature.oppose_count,
        "version": feature.version,
        "position": {"lat": feature.lat, "lng": feature.lng},
        "h3_cells": list(feature.h3_cells),
        "expires_at": feature.expires_at.isoformat() if feature.expires_at else None,
        "updated_at": feature.updated_at.isoformat(),
    }
