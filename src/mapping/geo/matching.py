from mapping.domain.models import Match
from mapping.geo.projection import angle_diff, from_local_xy, to_local_xy
from mapping.geo.segments import Segment

# A heading more than this far from both directions of the road is rejected.
# The cross street at the demo junction is 90 degrees off an eastbound trace,
# so nearest-road matching would pick the wrong segment.
MAX_HEADING_DIFF_DEG = 50
MAX_SNAP_DISTANCE_M = 25


def gps_factor(accuracy_m: float, max_accuracy_m: float) -> float | None:
    if accuracy_m > max_accuracy_m:
        return None
    if accuracy_m <= 5:
        return 1.0
    span = max(max_accuracy_m - 5, 1)
    return 1.0 - ((accuracy_m - 5) / span) * 0.6


def project_onto(lat: float, lng: float, segment: Segment) -> tuple[float, float, float, float]:
    """Return distance_m, offset_m, snapped lat, snapped lng."""

    lat0 = segment.points[0][0]
    px, py = to_local_xy(lat, lng, lat0)
    local = [to_local_xy(p_lat, p_lng, lat0) for p_lat, p_lng in segment.points]
    best_dist = float("inf")
    best_offset = 0.0
    best_xy = local[0]
    traveled = 0.0
    for (x1, y1), (x2, y2) in zip(local, local[1:]):
        dx, dy = x2 - x1, y2 - y1
        length = (dx * dx + dy * dy) ** 0.5
        if length == 0:
            continue
        t = max(0.0, min(1.0, ((px - x1) * dx + (py - y1) * dy) / (length * length)))
        qx, qy = x1 + t * dx, y1 + t * dy
        dist = ((px - qx) ** 2 + (py - qy) ** 2) ** 0.5
        if dist < best_dist:
            best_dist = dist
            best_offset = traveled + t * length
            best_xy = (qx, qy)
        traveled += length
    snapped_lat, snapped_lng = from_local_xy(best_xy[0], best_xy[1], lat0)
    return best_dist, best_offset, snapped_lat, snapped_lng


def choose_segment(
    lat: float,
    lng: float,
    heading_deg: float,
    accuracy_m: float,
    candidates: list[Segment],
    *,
    max_accuracy_m: float,
) -> tuple[Match | None, str | None]:
    factor = gps_factor(accuracy_m, max_accuracy_m)
    if factor is None:
        return None, "poor_gps"

    best: tuple[float, Match] | None = None
    snap_limit = max(MAX_SNAP_DISTANCE_M, accuracy_m * 1.5)
    for segment in candidates:
        distance_m, offset_m, snapped_lat, snapped_lng = project_onto(lat, lng, segment)
        if distance_m > snap_limit:
            continue
        forward = angle_diff(heading_deg, segment.bearing_deg)
        backward = angle_diff(heading_deg, (segment.bearing_deg + 180) % 360)
        if forward <= backward and forward <= MAX_HEADING_DIFF_DEG:
            direction = "FORWARD"
            heading_cost = forward
        elif backward < forward and backward <= MAX_HEADING_DIFF_DEG:
            direction = "BACKWARD"
            heading_cost = backward
        else:
            continue
        # Distance dominates. Heading breaks ties at junctions.
        rank = distance_m + heading_cost * 0.3
        match = Match(
            segment_id=segment.segment_id,
            offset_m=offset_m,
            lat=snapped_lat,
            lng=snapped_lng,
            direction=direction,
            distance_m=distance_m,
            gps_factor=factor,
        )
        if best is None or rank < best[0]:
            best = (rank, match)
    if best is None:
        return None, "off_road"
    return best[1], None
