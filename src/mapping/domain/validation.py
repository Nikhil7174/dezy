from datetime import datetime, timedelta

from mapping.domain.models import Observation


def time_rejection(captured_at: datetime, now: datetime, *, skew_seconds: int, max_age_seconds: int) -> str | None:
    if captured_at - now > timedelta(seconds=skew_seconds):
        return "future_timestamp"
    if now - captured_at > timedelta(seconds=max_age_seconds):
        return "stale_timestamp"
    return None


def speed_kph(lat1: float, lng1: float, t1: datetime, lat2: float, lng2: float, t2: datetime) -> float:
    from mapping.geo.projection import haversine_m

    distance_m = haversine_m(lat1, lng1, lat2, lng2)
    elapsed = (t2 - t1).total_seconds()
    if elapsed <= 0:
        return 0.0 if distance_m < 1 else float("inf")
    return (distance_m / elapsed) * 3.6


def speed_rejection(
    previous: tuple[float, float, datetime] | None,
    observation: Observation,
    *,
    max_speed_kph: float,
) -> str | None:
    """Reject impossible jumps against an older fix.

    A late observation is not compared with a newer stored fix. Doing so
    would punish out-of-order delivery for a trip that already happened.
    """

    if previous is None:
        return None
    prev_lat, prev_lng, prev_at = previous
    if observation.captured_at <= prev_at:
        return None
    speed = speed_kph(prev_lat, prev_lng, prev_at, observation.lat, observation.lng, observation.captured_at)
    if speed > max_speed_kph:
        return "impossible_speed"
    return None
