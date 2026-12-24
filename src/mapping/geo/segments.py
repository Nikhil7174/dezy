from dataclasses import dataclass

from mapping.geo.projection import bearing_deg, haversine_m


@dataclass(frozen=True)
class Segment:
    segment_id: str
    points: tuple[tuple[float, float], ...]  # (lat, lng)
    from_node: str
    to_node: str
    lanes: int
    speed_limit_kph: int | None
    bearing_deg: float
    length_m: float

    def public(self) -> dict:
        return {
            "segment_id": self.segment_id,
            "from_node": self.from_node,
            "to_node": self.to_node,
            "lanes": self.lanes,
            "speed_limit_kph": self.speed_limit_kph,
            "bearing_deg": round(self.bearing_deg, 2),
            "length_m": round(self.length_m, 1),
            "points": [{"lat": lat, "lng": lng} for lat, lng in self.points],
        }


def length_of(points: tuple[tuple[float, float], ...]) -> float:
    total = 0.0
    for (lat1, lng1), (lat2, lng2) in zip(points, points[1:]):
        total += haversine_m(lat1, lng1, lat2, lng2)
    return total


def make_segment(
    segment_id: str,
    points: list[tuple[float, float]],
    from_node: str,
    to_node: str,
    lanes: int,
    speed_limit_kph: int | None,
) -> Segment:
    coords = tuple(points)
    start, end = coords[0], coords[-1]
    return Segment(
        segment_id=segment_id,
        points=coords,
        from_node=from_node,
        to_node=to_node,
        lanes=lanes,
        speed_limit_kph=speed_limit_kph,
        bearing_deg=bearing_deg(start[0], start[1], end[0], end[1]),
        length_m=length_of(coords),
    )
