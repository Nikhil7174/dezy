from prometheus_client import Counter, Gauge, Histogram

INGEST_SECONDS = Histogram(
    "mapping_ingest_seconds",
    "Time to accept an observation batch",
    buckets=(0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.3, 0.5, 1, 2),
)
OBSERVATIONS = Counter(
    "mapping_observations_total",
    "Observations by outcome",
    ["result"],
)
STATE_CHANGES = Counter(
    "mapping_feature_state_changes_total",
    "Feature state transitions",
    ["state"],
)
DLQ = Counter("mapping_dlq_total", "Messages sent to the dead-letter topic", ["stage"])
OUTBOX_UNPUBLISHED = Gauge(
    "mapping_outbox_unpublished",
    "Outbox rows waiting for the relay",
)
PROCESSED = Counter(
    "mapping_messages_processed_total",
    "Queue messages processed",
    ["stage", "result"],
)
