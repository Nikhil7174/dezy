import math
from datetime import datetime

from mapping.domain.models import Evidence, Score
from mapping.domain.rules import FeatureRule


def clamp_reliability(reliability: float) -> float:
    return min(0.95, max(0.5, reliability))


def log_odds_weight(reliability: float) -> float:
    p = clamp_reliability(reliability)
    return math.log(p / (1.0 - p))


def decay_factor(age_seconds: float, half_life_seconds: float) -> float:
    if math.isinf(half_life_seconds) or age_seconds <= 0:
        return 1.0
    return 0.5 ** (age_seconds / half_life_seconds)


def confidence_from_score(score: float) -> float:
    # Numerically stable logistic.
    if score >= 0:
        z = math.exp(-score)
        return 1.0 / (1.0 + z)
    z = math.exp(score)
    return z / (1.0 + z)


def aggregate(items: list[Evidence], now: datetime, rule: FeatureRule) -> Score:
    """Score from the latest observation of each vehicle.

    Evidence older than the feature TTL is stored for audit but omitted here,
    so a late report cannot outweigh fresher evidence by being applied last.
    """

    latest: dict[str, Evidence] = {}
    for item in items:
        current = latest.get(item.vehicle_id)
        if current is None or _newer(item, current):
            latest[item.vehicle_id] = item

    total = rule.prior
    support = 0
    oppose = 0
    used: list[str] = []
    for item in latest.values():
        raw_age = (now - item.captured_at).total_seconds()
        if rule.ttl_seconds is not None and raw_age > rule.ttl_seconds:
            continue
        age = max(0.0, raw_age)
        weight = log_odds_weight(item.reliability) * item.gps_factor * decay_factor(age, rule.half_life_seconds)
        if item.polarity == "support":
            total += weight
            support += 1
        else:
            total -= weight
            oppose += 1
        used.append(item.observation_id)
    return Score(
        score=total,
        confidence=confidence_from_score(total),
        support_count=support,
        oppose_count=oppose,
        evidence_ids=tuple(used),
    )


def _newer(item: Evidence, current: Evidence) -> bool:
    if item.captured_at != current.captured_at:
        return item.captured_at > current.captured_at
    return item.received_at >= current.received_at
