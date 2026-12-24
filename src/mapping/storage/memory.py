import copy
from dataclasses import dataclass
from datetime import datetime

from mapping.domain.models import Evidence, Feature, OPEN_STATES


class VersionConflict(Exception):
    pass


class DuplicateObservation(Exception):
    pass


@dataclass
class ChangeRecord:
    event_id: str
    cell: str
    seq: int
    payload: dict
    created_at: datetime
    published_at: datetime | None = None


class MemoryMapStore:
    """In-memory map store with the same idempotency and version rules as Postgres.

    Used by tests. The running system uses PostgresMapStore.
    """

    def __init__(self) -> None:
        self.features: dict[str, Feature] = {}
        self.evidence: dict[tuple[str, str], Evidence] = {}
        self.history: list[dict] = []
        self.outbox: list[ChangeRecord] = []
        self.cells: dict[str, int] = {}

    def transaction(self):
        return _MemoryTransaction(self)

    async def has_observation(self, vehicle_id: str, observation_id: str) -> bool:
        return (vehicle_id, observation_id) in self.evidence

    async def list_features(self) -> list[Feature]:
        return [copy.deepcopy(feature) for feature in self.features.values()]

    async def clear_demo(self) -> int:
        """Drop live features and their evidence. Cell sequences stay put."""
        removed = len(self.features)
        self.features.clear()
        self.evidence.clear()
        self.history.clear()
        return removed

    async def open_ids(self) -> list[str]:
        return [
            feature_id
            for feature_id, feature in self.features.items()
            if feature.state in OPEN_STATES
        ]

    async def region(self, cells: list[str], *, include_retired: bool = False) -> dict:
        wanted = set(cells)
        visible = set(OPEN_STATES) | ({"RETIRED"} if include_retired else set())
        features = [
            feature
            for feature in self.features.values()
            if feature.state in visible and wanted.intersection(feature.h3_cells)
        ]
        features.sort(key=lambda feature: feature.feature_id)
        sequences = {cell: self.cells.get(cell, 0) for cell in cells}
        return {"features": features, "sequences": sequences}

    async def changes(self, cell: str, after_seq: int, limit: int = 500) -> dict:
        rows = [row for row in self.outbox if row.cell == cell]
        if not rows:
            return {"gone": False, "changes": [], "has_more": False}
        minimum = min(row.seq for row in rows)
        if after_seq < minimum - 1:
            return {"gone": True, "changes": [], "has_more": False}
        selected = sorted((row for row in rows if row.seq > after_seq), key=lambda row: row.seq)
        page = selected[:limit]
        return {
            "gone": False,
            "changes": [row.payload for row in page],
            "has_more": len(selected) > limit,
        }

    async def feature(self, feature_id: str) -> Feature | None:
        feature = self.features.get(feature_id)
        return copy.deepcopy(feature) if feature else None

    async def feature_history(self, feature_id: str) -> list[dict]:
        return [dict(row) for row in self.history if row["feature_id"] == feature_id]

    async def feature_evidence(self, feature_id: str) -> list[Evidence]:
        rows = [row for row in self.evidence.values() if row.feature_id == feature_id]
        return sorted(rows, key=lambda row: (row.captured_at, row.observation_id))

    def trim(self, cell: str, before_seq: int) -> None:
        self.outbox = [row for row in self.outbox if not (row.cell == cell and row.seq < before_seq)]

    async def unpublished(self, limit: int = 100) -> list[ChangeRecord]:
        pending = [row for row in self.outbox if row.published_at is None]
        pending.sort(key=lambda row: (row.cell, row.seq))
        return pending[:limit]

    async def mark_published(self, event_id: str, when: datetime) -> None:
        for row in self.outbox:
            if row.event_id == event_id and row.published_at is None:
                row.published_at = when
                return

    async def unpublished_count(self) -> int:
        return sum(1 for row in self.outbox if row.published_at is None)


class _MemoryTransaction:
    def __init__(self, store: MemoryMapStore) -> None:
        self._store = store
        self._snapshot = None

    async def __aenter__(self):
        self._snapshot = (
            copy.deepcopy(self._store.features),
            copy.deepcopy(self._store.evidence),
            copy.deepcopy(self._store.history),
            copy.deepcopy(self._store.outbox),
            dict(self._store.cells),
        )
        return self

    async def __aexit__(self, exc_type, exc, tb):
        if exc_type is not None and self._snapshot is not None:
            features, evidence, history, outbox, cells = self._snapshot
            self._store.features = features
            self._store.evidence = evidence
            self._store.history = history
            self._store.outbox = outbox
            self._store.cells = cells
        return False

    async def evidence_exists(self, vehicle_id: str, observation_id: str) -> bool:
        return (vehicle_id, observation_id) in self._store.evidence

    async def lock_feature(self, feature_id: str) -> Feature | None:
        feature = self._store.features.get(feature_id)
        return copy.deepcopy(feature) if feature else None

    async def find_feature(
        self,
        *,
        segment_id: str,
        feature_type: str,
        direction: str,
        lane: int,
        offset_m: float,
        distance_m: float,
    ) -> Feature | None:
        matches = [
            feature
            for feature in self._store.features.values()
            if feature.segment_id == segment_id
            and feature.type == feature_type
            and feature.direction == direction
            and feature.lane == lane
            and feature.state in OPEN_STATES
            and abs(feature.offset_m - offset_m) <= distance_m
        ]
        if not matches:
            return None
        matches.sort(key=lambda feature: (abs(feature.offset_m - offset_m), feature.created_at))
        return copy.deepcopy(matches[0])

    async def insert_feature(self, feature: Feature) -> None:
        self._store.features[feature.feature_id] = copy.deepcopy(feature)

    async def update_feature(self, feature: Feature, expected_version: int) -> bool:
        current = self._store.features[feature.feature_id]
        if current.version != expected_version:
            return False
        self._store.features[feature.feature_id] = copy.deepcopy(feature)
        return True

    async def touch(self, feature_id: str, expires_at: datetime | None, updated_at: datetime) -> None:
        feature = self._store.features[feature_id]
        feature.expires_at = expires_at
        feature.updated_at = updated_at

    async def insert_evidence(self, evidence: Evidence) -> bool:
        key = (evidence.vehicle_id, evidence.observation_id)
        if key in self._store.evidence:
            return False
        self._store.evidence[key] = evidence
        return True

    async def latest_evidence(self, feature_id: str) -> list[Evidence]:
        return [row for row in self._store.evidence.values() if row.feature_id == feature_id and row.applied]

    async def add_history(self, row: dict) -> None:
        self._store.history.append(dict(row))

    async def next_seq(self, cell: str) -> int:
        seq = self._store.cells.get(cell, 0) + 1
        self._store.cells[cell] = seq
        return seq

    async def add_outbox(self, record: ChangeRecord) -> None:
        self._store.outbox.append(record)
