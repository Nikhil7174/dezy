from mapping.geo.segments import Segment, make_segment

# A short Bengaluru graph used by the laptop demo and the matcher tests.
# s-ew-2 is the east-west block that holds the scripted closures.
_EW = 12.9716


def demo_segments() -> list[Segment]:
    specs = [
        ("s-ew-1", [( _EW, 77.5900), (_EW, 77.5930)], "n1", "n2", 2, 40),
        ("s-ew-2", [(_EW, 77.5930), (_EW, 77.5960)], "n2", "n3", 2, 40),
        ("s-ew-3", [(_EW, 77.5960), (_EW, 77.5990)], "n3", "n4", 2, 40),
        ("s-ns-1", [(12.9690, 77.5946), (_EW, 77.5946)], "n5", "n-cross", 2, 30),
        ("s-ns-2", [(_EW, 77.5946), (12.9742, 77.5946)], "n-cross", "n6", 2, 30),
    ]
    return [
        make_segment(segment_id, points, from_node, to_node, lanes, speed)
        for segment_id, points, from_node, to_node, lanes, speed in specs
    ]


def segment_by_id() -> dict[str, Segment]:
    return {segment.segment_id: segment for segment in demo_segments()}
