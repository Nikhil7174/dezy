CREATE EXTENSION IF NOT EXISTS postgis;

CREATE TABLE road_segments (
    segment_id TEXT PRIMARY KEY,
    geometry geometry(LineString, 4326) NOT NULL,
    from_node TEXT NOT NULL,
    to_node TEXT NOT NULL,
    lanes INTEGER NOT NULL,
    speed_limit_kph INTEGER,
    bearing_deg DOUBLE PRECISION NOT NULL,
    length_m DOUBLE PRECISION NOT NULL,
    version INTEGER NOT NULL DEFAULT 1
);

CREATE INDEX road_segments_gix ON road_segments USING GIST (geometry);

CREATE TABLE map_features (
    feature_id TEXT PRIMARY KEY,
    segment_id TEXT NOT NULL REFERENCES road_segments (segment_id),
    offset_m DOUBLE PRECISION NOT NULL,
    direction TEXT NOT NULL CHECK (direction IN ('FORWARD', 'BACKWARD')),
    lane INTEGER NOT NULL,
    type TEXT NOT NULL,
    kind TEXT NOT NULL CHECK (kind IN ('temporary', 'condition', 'permanent')),
    state TEXT NOT NULL CHECK (state IN ('CANDIDATE', 'ACTIVE', 'DISPUTED', 'RETIRED', 'EXPIRED')),
    confidence DOUBLE PRECISION NOT NULL,
    score DOUBLE PRECISION NOT NULL,
    support_count INTEGER NOT NULL,
    oppose_count INTEGER NOT NULL,
    version INTEGER NOT NULL,
    h3_cells TEXT[] NOT NULL,
    lat DOUBLE PRECISION NOT NULL,
    lng DOUBLE PRECISION NOT NULL,
    expires_at TIMESTAMPTZ,
    created_at TIMESTAMPTZ NOT NULL,
    updated_at TIMESTAMPTZ NOT NULL
);

CREATE INDEX map_features_match_idx
    ON map_features (segment_id, type, direction, lane, offset_m);

CREATE INDEX map_features_cells_idx ON map_features USING GIN (h3_cells);

CREATE TABLE evidence (
    vehicle_id TEXT NOT NULL,
    observation_id TEXT NOT NULL,
    feature_id TEXT REFERENCES map_features (feature_id),
    polarity TEXT NOT NULL CHECK (polarity IN ('support', 'oppose')),
    reliability DOUBLE PRECISION NOT NULL,
    gps_factor DOUBLE PRECISION NOT NULL,
    captured_at TIMESTAMPTZ NOT NULL,
    received_at TIMESTAMPTZ NOT NULL,
    lat DOUBLE PRECISION NOT NULL,
    lng DOUBLE PRECISION NOT NULL,
    applied BOOLEAN NOT NULL,
    trace_id TEXT NOT NULL,
    PRIMARY KEY (vehicle_id, observation_id)
);

CREATE INDEX evidence_feature_idx
    ON evidence (feature_id, vehicle_id, captured_at DESC);

CREATE TABLE feature_history (
    id BIGSERIAL PRIMARY KEY,
    feature_id TEXT NOT NULL,
    version INTEGER NOT NULL,
    old_value JSONB,
    new_value JSONB NOT NULL,
    reason TEXT NOT NULL,
    evidence_ids JSONB NOT NULL,
    rule_version TEXT NOT NULL,
    trace_id TEXT NOT NULL,
    created_at TIMESTAMPTZ NOT NULL,
    UNIQUE (feature_id, version)
);

CREATE TABLE cell_sequence (
    h3_cell TEXT PRIMARY KEY,
    last_seq BIGINT NOT NULL
);

CREATE TABLE outbox (
    event_id TEXT PRIMARY KEY,
    h3_cell TEXT NOT NULL,
    seq BIGINT NOT NULL,
    payload JSONB NOT NULL,
    created_at TIMESTAMPTZ NOT NULL,
    published_at TIMESTAMPTZ,
    UNIQUE (h3_cell, seq)
);

CREATE INDEX outbox_cell_seq_idx ON outbox (h3_cell, seq);

CREATE INDEX outbox_unpublished_idx ON outbox (h3_cell, seq) WHERE published_at IS NULL;

CREATE TABLE vehicle_fixes (
    vehicle_id TEXT PRIMARY KEY,
    lat DOUBLE PRECISION NOT NULL,
    lng DOUBLE PRECISION NOT NULL,
    captured_at TIMESTAMPTZ NOT NULL
);
