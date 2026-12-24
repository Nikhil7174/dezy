import json

from mapping.geo.projection import haversine_m
from mapping.geo.segments import Segment


class MemorySegmentIndex:
    def __init__(self, segments: list[Segment]) -> None:
        self._segments = list(segments)

    async def near(self, lat: float, lng: float, radius_m: float) -> list[Segment]:
        del lat, lng, radius_m
        return list(self._segments)

    async def all(self) -> list[Segment]:
        return list(self._segments)

    async def get(self, segment_id: str) -> Segment | None:
        for segment in self._segments:
            if segment.segment_id == segment_id:
                return segment
        return None


def _segment_from_row(row: dict) -> Segment:
    raw = row["geojson"]
    geo = json.loads(raw) if isinstance(raw, str) else raw
    points = tuple((pair[1], pair[0]) for pair in geo["coordinates"])
    return Segment(
        segment_id=row["segment_id"],
        points=points,
        from_node=row["from_node"],
        to_node=row["to_node"],
        lanes=row["lanes"],
        speed_limit_kph=row["speed_limit_kph"],
        bearing_deg=row["bearing_deg"],
        length_m=row["length_m"],
    )


_COLUMNS = """
    segment_id, from_node, to_node, lanes, speed_limit_kph, bearing_deg, length_m,
    ST_AsGeoJSON(geometry) AS geojson
"""


class PostgresSegmentIndex:
    def __init__(self, pool) -> None:
        self._pool = pool

    async def near(self, lat: float, lng: float, radius_m: float) -> list[Segment]:
        async with self._pool.connection() as conn:
            cur = await conn.execute(
                f"""
                SELECT {_COLUMNS}
                FROM road_segments
                WHERE ST_DWithin(
                    geometry::geography,
                    ST_SetSRID(ST_MakePoint(%s, %s), 4326)::geography,
                    %s
                )
                """,
                (lng, lat, radius_m),
            )
            rows = await cur.fetchall()
        return [_segment_from_row(row) for row in rows]

    async def all(self) -> list[Segment]:
        async with self._pool.connection() as conn:
            cur = await conn.execute(f"SELECT {_COLUMNS} FROM road_segments ORDER BY segment_id")
            rows = await cur.fetchall()
        return [_segment_from_row(row) for row in rows]

    async def get(self, segment_id: str) -> Segment | None:
        async with self._pool.connection() as conn:
            cur = await conn.execute(
                f"SELECT {_COLUMNS} FROM road_segments WHERE segment_id = %s",
                (segment_id,),
            )
            row = await cur.fetchone()
        return _segment_from_row(row) if row else None


def closest_distance(lat: float, lng: float, segment: Segment) -> float:
    return min(haversine_m(lat, lng, point_lat, point_lng) for point_lat, point_lng in segment.points)
