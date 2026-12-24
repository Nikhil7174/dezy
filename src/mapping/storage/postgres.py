from datetime import datetime

from psycopg.rows import dict_row
from psycopg.types.json import Json
from psycopg_pool import AsyncConnectionPool

from mapping.domain.models import OPEN_STATES, Evidence, Feature
from mapping.storage.memory import ChangeRecord


def feature_from_row(row: dict) -> Feature:
    cells = row["h3_cells"] or []
    return Feature(
        feature_id=row["feature_id"],
        segment_id=row["segment_id"],
        offset_m=row["offset_m"],
        direction=row["direction"],
        lane=row["lane"],
        type=row["type"],
        kind=row["kind"],
        state=row["state"],
        confidence=row["confidence"],
        score=row["score"],
        support_count=row["support_count"],
        oppose_count=row["oppose_count"],
        version=row["version"],
        h3_cells=tuple(cells),
        lat=row["lat"],
        lng=row["lng"],
        expires_at=row["expires_at"],
        created_at=row["created_at"],
        updated_at=row["updated_at"],
    )


def evidence_from_row(row: dict) -> Evidence:
    return Evidence(
        vehicle_id=row["vehicle_id"],
        observation_id=row["observation_id"],
        feature_id=row["feature_id"],
        polarity=row["polarity"],
        reliability=row["reliability"],
        gps_factor=row["gps_factor"],
        captured_at=row["captured_at"],
        received_at=row["received_at"],
        lat=row["lat"],
        lng=row["lng"],
        applied=row["applied"],
        trace_id=row["trace_id"],
    )


class PostgresMapStore:
    def __init__(self, pool: AsyncConnectionPool) -> None:
        self._pool = pool

    @classmethod
    async def connect(cls, database_url: str) -> tuple[AsyncConnectionPool, "PostgresMapStore"]:
        pool = AsyncConnectionPool(
            database_url,
            min_size=1,
            max_size=8,
            kwargs={"row_factory": dict_row},
            open=False,
        )
        await pool.open(wait=True, timeout=10)
        return pool, cls(pool)

    async def ping(self) -> bool:
        try:
            async with self._pool.connection() as conn:
                await conn.execute("SELECT 1")
            return True
        except Exception:
            return False

    def transaction(self):
        return _PostgresTransaction(self._pool)

    async def has_observation(self, vehicle_id: str, observation_id: str) -> bool:
        async with self._pool.connection() as conn:
            cur = await conn.execute(
                "SELECT 1 FROM evidence WHERE vehicle_id = %s AND observation_id = %s",
                (vehicle_id, observation_id),
            )
            return await cur.fetchone() is not None

    async def clear_demo(self) -> int:
        """Drop live features and their evidence. Cell sequences stay put."""
        async with self._pool.connection() as conn:
            async with conn.transaction():
                cur = await conn.execute("SELECT COUNT(*) AS removed FROM map_features")
                row = await cur.fetchone()
                removed = int(row["removed"]) if row else 0
                await conn.execute("DELETE FROM evidence")
                await conn.execute("DELETE FROM feature_history")
                await conn.execute("DELETE FROM map_features")
        return removed

    async def list_features(self) -> list[Feature]:
        async with self._pool.connection() as conn:
            cur = await conn.execute("SELECT * FROM map_features ORDER BY feature_id")
            rows = await cur.fetchall()
        return [feature_from_row(row) for row in rows]

    async def open_ids(self) -> list[str]:
        async with self._pool.connection() as conn:
            cur = await conn.execute(
                "SELECT feature_id FROM map_features WHERE state = ANY(%s) ORDER BY feature_id",
                (list(OPEN_STATES),),
            )
            rows = await cur.fetchall()
        return [row["feature_id"] for row in rows]

    async def region(self, cells: list[str], *, include_retired: bool = False) -> dict:
        states = list(OPEN_STATES) + (["RETIRED"] if include_retired else [])
        async with self._pool.connection() as conn:
            cur = await conn.execute(
                """
                SELECT * FROM map_features
                WHERE h3_cells && %s::text[]
                  AND state = ANY(%s)
                ORDER BY feature_id
                """,
                (cells, states),
            )
            features = [feature_from_row(row) for row in await cur.fetchall()]
            cur = await conn.execute(
                "SELECT h3_cell, last_seq FROM cell_sequence WHERE h3_cell = ANY(%s)",
                (cells,),
            )
            found = {row["h3_cell"]: row["last_seq"] for row in await cur.fetchall()}
        return {"features": features, "sequences": {cell: int(found.get(cell, 0)) for cell in cells}}

    async def changes(self, cell: str, after_seq: int, limit: int = 500) -> dict:
        async with self._pool.connection() as conn:
            cur = await conn.execute(
                "SELECT MIN(seq) AS min_seq FROM outbox WHERE h3_cell = %s",
                (cell,),
            )
            row = await cur.fetchone()
            minimum = row["min_seq"] if row else None
            if minimum is not None and after_seq < int(minimum) - 1:
                return {"gone": True, "changes": [], "has_more": False}
            cur = await conn.execute(
                """
                SELECT payload FROM outbox
                WHERE h3_cell = %s AND seq > %s
                ORDER BY seq
                LIMIT %s
                """,
                (cell, after_seq, limit + 1),
            )
            payloads = [item["payload"] for item in await cur.fetchall()]
        page = payloads[:limit]
        return {"gone": False, "changes": page, "has_more": len(payloads) > limit}

    async def feature(self, feature_id: str) -> Feature | None:
        async with self._pool.connection() as conn:
            cur = await conn.execute(
                "SELECT * FROM map_features WHERE feature_id = %s",
                (feature_id,),
            )
            row = await cur.fetchone()
        return feature_from_row(row) if row else None

    async def feature_history(self, feature_id: str) -> list[dict]:
        async with self._pool.connection() as conn:
            cur = await conn.execute(
                """
                SELECT feature_id, version, old_value, new_value, reason, evidence_ids,
                       rule_version, trace_id, created_at
                FROM feature_history
                WHERE feature_id = %s
                ORDER BY version
                """,
                (feature_id,),
            )
            rows = await cur.fetchall()
        return [_history_public(row) for row in rows]

    async def feature_evidence(self, feature_id: str) -> list[Evidence]:
        async with self._pool.connection() as conn:
            cur = await conn.execute(
                """
                SELECT * FROM evidence
                WHERE feature_id = %s
                ORDER BY captured_at, observation_id
                """,
                (feature_id,),
            )
            rows = await cur.fetchall()
        return [evidence_from_row(row) for row in rows]

    async def unpublished(self, limit: int = 100) -> list[ChangeRecord]:
        async with self._pool.connection() as conn:
            cur = await conn.execute(
                """
                SELECT event_id, h3_cell, seq, payload, created_at
                FROM outbox
                WHERE published_at IS NULL
                ORDER BY h3_cell, seq
                LIMIT %s
                """,
                (limit,),
            )
            rows = await cur.fetchall()
        return [
            ChangeRecord(
                event_id=row["event_id"],
                cell=row["h3_cell"],
                seq=row["seq"],
                payload=row["payload"],
                created_at=row["created_at"],
            )
            for row in rows
        ]

    async def mark_published(self, event_id: str, when: datetime) -> None:
        async with self._pool.connection() as conn:
            async with conn.transaction():
                await conn.execute(
                    """
                    UPDATE outbox
                    SET published_at = %s
                    WHERE event_id = %s AND published_at IS NULL
                    """,
                    (when, event_id),
                )

    async def unpublished_count(self) -> int:
        async with self._pool.connection() as conn:
            cur = await conn.execute(
                "SELECT count(*) AS n FROM outbox WHERE published_at IS NULL"
            )
            row = await cur.fetchone()
        return int(row["n"])


def _history_public(row: dict) -> dict:
    created = row["created_at"]
    return {
        "feature_id": row["feature_id"],
        "version": row["version"],
        "old_value": row["old_value"],
        "new_value": row["new_value"],
        "reason": row["reason"],
        "evidence_ids": row["evidence_ids"],
        "rule_version": row["rule_version"],
        "trace_id": row["trace_id"],
        "created_at": created.isoformat() if isinstance(created, datetime) else created,
    }


class _PostgresTransaction:
    def __init__(self, pool: AsyncConnectionPool) -> None:
        self._pool = pool

    async def __aenter__(self):
        self._ctx = self._pool.connection()
        self._conn = await self._ctx.__aenter__()
        self._tx = self._conn.transaction()
        await self._tx.__aenter__()
        return self

    async def __aexit__(self, exc_type, exc, tb):
        await self._tx.__aexit__(exc_type, exc, tb)
        await self._ctx.__aexit__(exc_type, exc, tb)
        return False

    async def evidence_exists(self, vehicle_id: str, observation_id: str) -> bool:
        cur = await self._conn.execute(
            """
            SELECT 1 FROM evidence
            WHERE vehicle_id = %s AND observation_id = %s
            """,
            (vehicle_id, observation_id),
        )
        return await cur.fetchone() is not None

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
        cur = await self._conn.execute(
            """
            SELECT * FROM map_features
            WHERE segment_id = %s
              AND type = %s
              AND direction = %s
              AND lane = %s
              AND state = ANY(%s)
              AND abs(offset_m - %s) <= %s
            ORDER BY abs(offset_m - %s), created_at
            LIMIT 1
            FOR UPDATE
            """,
            (
                segment_id,
                feature_type,
                direction,
                lane,
                list(OPEN_STATES),
                offset_m,
                distance_m,
                offset_m,
            ),
        )
        row = await cur.fetchone()
        return feature_from_row(row) if row else None

    async def lock_feature(self, feature_id: str) -> Feature | None:
        cur = await self._conn.execute(
            "SELECT * FROM map_features WHERE feature_id = %s FOR UPDATE",
            (feature_id,),
        )
        row = await cur.fetchone()
        return feature_from_row(row) if row else None

    async def insert_feature(self, feature: Feature) -> None:
        await self._conn.execute(
            """
            INSERT INTO map_features (
                feature_id, segment_id, offset_m, direction, lane, type, kind, state,
                confidence, score, support_count, oppose_count, version, h3_cells,
                lat, lng, expires_at, created_at, updated_at
            )
            VALUES (
                %s, %s, %s, %s, %s, %s, %s, %s,
                %s, %s, %s, %s, %s, %s,
                %s, %s, %s, %s, %s
            )
            """,
            (
                feature.feature_id,
                feature.segment_id,
                feature.offset_m,
                feature.direction,
                feature.lane,
                feature.type,
                feature.kind,
                feature.state,
                feature.confidence,
                feature.score,
                feature.support_count,
                feature.oppose_count,
                feature.version,
                list(feature.h3_cells),
                feature.lat,
                feature.lng,
                feature.expires_at,
                feature.created_at,
                feature.updated_at,
            ),
        )

    async def update_feature(self, feature: Feature, expected_version: int) -> bool:
        cur = await self._conn.execute(
            """
            UPDATE map_features SET
                state = %s,
                confidence = %s,
                score = %s,
                support_count = %s,
                oppose_count = %s,
                version = %s,
                expires_at = %s,
                updated_at = %s
            WHERE feature_id = %s AND version = %s
            """,
            (
                feature.state,
                feature.confidence,
                feature.score,
                feature.support_count,
                feature.oppose_count,
                feature.version,
                feature.expires_at,
                feature.updated_at,
                feature.feature_id,
                expected_version,
            ),
        )
        return cur.rowcount == 1

    async def touch(self, feature_id: str, expires_at: datetime | None, updated_at: datetime) -> None:
        await self._conn.execute(
            """
            UPDATE map_features
            SET expires_at = %s, updated_at = %s
            WHERE feature_id = %s
            """,
            (expires_at, updated_at, feature_id),
        )

    async def insert_evidence(self, evidence: Evidence) -> bool:
        cur = await self._conn.execute(
            """
            INSERT INTO evidence (
                vehicle_id, observation_id, feature_id, polarity, reliability, gps_factor,
                captured_at, received_at, lat, lng, applied, trace_id
            )
            VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
            ON CONFLICT DO NOTHING
            """,
            (
                evidence.vehicle_id,
                evidence.observation_id,
                evidence.feature_id,
                evidence.polarity,
                evidence.reliability,
                evidence.gps_factor,
                evidence.captured_at,
                evidence.received_at,
                evidence.lat,
                evidence.lng,
                evidence.applied,
                evidence.trace_id,
            ),
        )
        return cur.rowcount == 1

    async def latest_evidence(self, feature_id: str) -> list[Evidence]:
        cur = await self._conn.execute(
            """
            SELECT * FROM evidence
            WHERE feature_id = %s AND applied
            """,
            (feature_id,),
        )
        return [evidence_from_row(row) for row in await cur.fetchall()]

    async def add_history(self, row: dict) -> None:
        await self._conn.execute(
            """
            INSERT INTO feature_history (
                feature_id, version, old_value, new_value, reason, evidence_ids,
                rule_version, trace_id, created_at
            )
            VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s)
            """,
            (
                row["feature_id"],
                row["version"],
                Json(row["old_value"]) if row["old_value"] is not None else None,
                Json(row["new_value"]),
                row["reason"],
                Json(row["evidence_ids"]),
                row["rule_version"],
                row["trace_id"],
                row["created_at"],
            ),
        )

    async def next_seq(self, cell: str) -> int:
        cur = await self._conn.execute(
            """
            INSERT INTO cell_sequence (h3_cell, last_seq)
            VALUES (%s, 1)
            ON CONFLICT (h3_cell) DO UPDATE
            SET last_seq = cell_sequence.last_seq + 1
            RETURNING last_seq
            """,
            (cell,),
        )
        row = await cur.fetchone()
        return int(row["last_seq"])

    async def add_outbox(self, record: ChangeRecord) -> None:
        await self._conn.execute(
            """
            INSERT INTO outbox (event_id, h3_cell, seq, payload, created_at)
            VALUES (%s, %s, %s, %s, %s)
            """,
            (record.event_id, record.cell, record.seq, Json(record.payload), record.created_at),
        )
