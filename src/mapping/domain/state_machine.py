from datetime import datetime, timedelta

from mapping.domain.models import Feature, Score
from mapping.domain.rules import FeatureRule


def next_state(feature: Feature, score: Score, now: datetime, rule: FeatureRule) -> str:
    """One transition. A large confidence drop does not skip DISPUTED."""

    state = feature.state
    confidence = score.confidence
    if state == "CANDIDATE":
        if confidence >= rule.active_confidence and score.support_count >= rule.min_support_vehicles:
            return "ACTIVE"
        if now >= feature.created_at + timedelta(seconds=rule.candidate_timeout_seconds):
            return "EXPIRED"
        return "CANDIDATE"
    if state == "ACTIVE":
        if confidence < rule.dispute_confidence:
            return "DISPUTED"
        if feature.expires_at is not None and now >= feature.expires_at:
            return "EXPIRED"
        return "ACTIVE"
    if state == "DISPUTED":
        if confidence >= rule.active_confidence and score.support_count >= rule.min_support_vehicles:
            return "ACTIVE"
        if confidence < rule.retire_confidence:
            return "RETIRED"
        if feature.expires_at is not None and now >= feature.expires_at:
            return "EXPIRED"
        return "DISPUTED"
    return state


def renewed_expiry(items: list, rule: FeatureRule, current: datetime | None) -> datetime | None:
    if rule.ttl_seconds is None:
        return None
    supports = [item for item in items if item.polarity == "support"]
    if not supports:
        return current
    latest = max(item.captured_at for item in supports)
    return latest + timedelta(seconds=rule.ttl_seconds)


def materially_changed(previous: Feature, state: str, score: Score) -> bool:
    if previous.state != state:
        return True
    if previous.support_count != score.support_count or previous.oppose_count != score.oppose_count:
        return True
    return abs(previous.confidence - score.confidence) >= 0.05
