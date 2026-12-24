from dataclasses import dataclass


@dataclass(frozen=True)
class FeatureRule:
    """Scoring and lifecycle parameters for one feature type.

    Confidence numbers in the design note use prior=-1.5 and p=0.8.
    These are starting values, not values tuned on labelled data.
    """

    type: str
    kind: str
    match_distance_m: float
    prior: float
    half_life_seconds: float
    ttl_seconds: float | None
    candidate_timeout_seconds: float
    min_support_vehicles: int = 3
    active_confidence: float = 0.9
    dispute_confidence: float = 0.7
    retire_confidence: float = 0.3


# half_life math.inf means permanent features do not decay.
_HOUR = 3600
_DAY = 86400

RULES: dict[str, FeatureRule] = {
    "ROAD_CLOSURE": FeatureRule(
        type="ROAD_CLOSURE",
        kind="temporary",
        match_distance_m=40,
        prior=-1.5,
        half_life_seconds=2 * _HOUR,
        ttl_seconds=6 * _HOUR,
        candidate_timeout_seconds=30 * 60,
    ),
    "OBSTACLE": FeatureRule(
        type="OBSTACLE",
        kind="temporary",
        match_distance_m=25,
        prior=-1.5,
        half_life_seconds=1 * _HOUR,
        ttl_seconds=3 * _HOUR,
        candidate_timeout_seconds=20 * 60,
    ),
    "POTHOLE": FeatureRule(
        type="POTHOLE",
        kind="condition",
        match_distance_m=15,
        prior=-1.5,
        half_life_seconds=14 * _DAY,
        ttl_seconds=60 * _DAY,
        candidate_timeout_seconds=2 * _DAY,
    ),
    "SIGN": FeatureRule(
        type="SIGN",
        kind="condition",
        match_distance_m=30,
        prior=-1.5,
        half_life_seconds=30 * _DAY,
        ttl_seconds=None,
        candidate_timeout_seconds=7 * _DAY,
    ),
    "SPEED_LIMIT": FeatureRule(
        type="SPEED_LIMIT",
        kind="permanent",
        match_distance_m=30,
        prior=-2.0,
        half_life_seconds=float("inf"),
        ttl_seconds=None,
        candidate_timeout_seconds=7 * _DAY,
        min_support_vehicles=5,
    ),
}

RULE_VERSION = "rules-v1"


def rule_for(feature_type: str) -> FeatureRule:
    try:
        return RULES[feature_type]
    except KeyError as exc:
        raise ValueError(f"unknown feature type {feature_type}") from exc
