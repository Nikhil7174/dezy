from datetime import datetime

from mapping.domain.models import Match, MatchedObservation, Observation


def dump_observation(observation: Observation) -> dict:
    return {
        "observation_id": observation.observation_id,
        "vehicle_id": observation.vehicle_id,
        "type": observation.type,
        "action": observation.action,
        "captured_at": observation.captured_at.isoformat(),
        "received_at": observation.received_at.isoformat(),
        "lat": observation.lat,
        "lng": observation.lng,
        "accuracy_m": observation.accuracy_m,
        "heading_deg": observation.heading_deg,
        "detection_confidence": observation.detection_confidence,
        "lane": observation.lane,
        "trace_id": observation.trace_id,
    }


def load_observation(payload: dict) -> Observation:
    return Observation(
        observation_id=payload["observation_id"],
        vehicle_id=payload["vehicle_id"],
        type=payload["type"],
        action=payload["action"],
        captured_at=datetime.fromisoformat(payload["captured_at"]),
        received_at=datetime.fromisoformat(payload["received_at"]),
        lat=payload["lat"],
        lng=payload["lng"],
        accuracy_m=payload["accuracy_m"],
        heading_deg=payload["heading_deg"],
        detection_confidence=payload["detection_confidence"],
        lane=payload["lane"],
        trace_id=payload["trace_id"],
    )


def dump_matched(matched: MatchedObservation) -> dict:
    match = matched.match
    return {
        "observation": dump_observation(matched.observation),
        "match": {
            "segment_id": match.segment_id,
            "offset_m": match.offset_m,
            "lat": match.lat,
            "lng": match.lng,
            "direction": match.direction,
            "distance_m": match.distance_m,
            "gps_factor": match.gps_factor,
        },
    }


def load_matched(payload: dict) -> MatchedObservation:
    match = payload["match"]
    return MatchedObservation(
        observation=load_observation(payload["observation"]),
        match=Match(
            segment_id=match["segment_id"],
            offset_m=match["offset_m"],
            lat=match["lat"],
            lng=match["lng"],
            direction=match["direction"],
            distance_m=match["distance_m"],
            gps_factor=match["gps_factor"],
        ),
    )
