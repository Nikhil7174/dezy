from datetime import datetime

from mapping.domain.models import Observation
from mapping.domain.validation import speed_rejection


class MemoryFixes:
    def __init__(self) -> None:
        self._fixes: dict[str, tuple[float, float, datetime]] = {}

    async def evaluate(self, observation: Observation, max_speed_kph: float) -> str | None:
        previous = self._fixes.get(observation.vehicle_id)
        reason = speed_rejection(previous, observation, max_speed_kph=max_speed_kph)
        if reason:
            return reason
        if previous is None or observation.captured_at > previous[2]:
            self._fixes[observation.vehicle_id] = (
                observation.lat,
                observation.lng,
                observation.captured_at,
            )
        return None


class PostgresFixes:
    def __init__(self, pool) -> None:
        self._pool = pool

    async def evaluate(self, observation: Observation, max_speed_kph: float) -> str | None:
        async with self._pool.connection() as conn:
            async with conn.transaction():
                cur = await conn.execute(
                    """
                    SELECT lat, lng, captured_at
                    FROM vehicle_fixes
                    WHERE vehicle_id = %s
                    FOR UPDATE
                    """,
                    (observation.vehicle_id,),
                )
                row = await cur.fetchone()
                previous = (row["lat"], row["lng"], row["captured_at"]) if row else None
                reason = speed_rejection(previous, observation, max_speed_kph=max_speed_kph)
                if reason:
                    return reason
                if previous is None or observation.captured_at > previous[2]:
                    await conn.execute(
                        """
                        INSERT INTO vehicle_fixes (vehicle_id, lat, lng, captured_at)
                        VALUES (%s, %s, %s, %s)
                        ON CONFLICT (vehicle_id) DO UPDATE
                        SET lat = EXCLUDED.lat,
                            lng = EXCLUDED.lng,
                            captured_at = EXCLUDED.captured_at
                        """,
                        (observation.vehicle_id, observation.lat, observation.lng, observation.captured_at),
                    )
                return None
