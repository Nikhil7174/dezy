INSERT INTO road_segments (
    segment_id, geometry, from_node, to_node, lanes, speed_limit_kph, bearing_deg, length_m
)
SELECT
    v.segment_id,
    geom,
    v.from_node,
    v.to_node,
    v.lanes,
    v.speed_limit_kph,
    degrees(ST_Azimuth(ST_StartPoint(geom)::geography, ST_EndPoint(geom)::geography)),
    ST_Length(geom::geography)
FROM (
    VALUES
        ('s-ew-1'::text, 'LINESTRING(77.5900 12.9716, 77.5930 12.9716)'::text, 'n1'::text, 'n2'::text, 2, 40),
        ('s-ew-2', 'LINESTRING(77.5930 12.9716, 77.5960 12.9716)', 'n2', 'n3', 2, 40),
        ('s-ew-3', 'LINESTRING(77.5960 12.9716, 77.5990 12.9716)', 'n3', 'n4', 2, 40),
        ('s-ns-1', 'LINESTRING(77.5946 12.9690, 77.5946 12.9716)', 'n5', 'n-cross', 2, 30),
        ('s-ns-2', 'LINESTRING(77.5946 12.9716, 77.5946 12.9742)', 'n-cross', 'n6', 2, 30)
) AS v(segment_id, wkt, from_node, to_node, lanes, speed_limit_kph)
CROSS JOIN LATERAL (
    SELECT ST_SetSRID(ST_GeomFromText(v.wkt), 4326) AS geom
) g
ON CONFLICT (segment_id) DO NOTHING;
