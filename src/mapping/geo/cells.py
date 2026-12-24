import h3

from mapping.geo.projection import haversine_m


def sample_line(points: tuple[tuple[float, float], ...] | list[tuple[float, float]], step_m: float = 60) -> list[tuple[float, float]]:
    coords = list(points)
    if not coords:
        return []
    samples = [coords[0]]
    for start, end in zip(coords, coords[1:]):
        distance = haversine_m(start[0], start[1], end[0], end[1])
        steps = max(1, int(distance // step_m))
        for index in range(1, steps + 1):
            t = index / steps
            samples.append((start[0] + (end[0] - start[0]) * t, start[1] + (end[1] - start[1]) * t))
    return samples


def cells_for_points(points: list[tuple[float, float]], resolution: int) -> tuple[str, ...]:
    found: set[str] = set()
    for lat, lng in points:
        found.add(h3.latlng_to_cell(lat, lng, resolution))
    return tuple(sorted(found))


def cells_for_feature(
    lat: float,
    lng: float,
    segment_points: tuple[tuple[float, float], ...],
    resolution: int,
) -> tuple[str, ...]:
    # One event per cell the segment crosses, plus the feature point.
    # Cells are sorted so writers lock them in a stable order.
    return cells_for_points([(lat, lng), *sample_line(segment_points)], resolution)
