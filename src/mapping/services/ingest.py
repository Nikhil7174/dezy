import logging
import time
from dataclasses import dataclass, field

from mapping.config import Settings
from mapping.domain.models import Observation
from mapping.domain.validation import time_rejection
from mapping.messaging.memory import BrokerUnavailable
from mapping.messaging.topics import RAW
from mapping.metrics import INGEST_SECONDS, OBSERVATIONS
from mapping.services.messages import dump_observation

log = logging.getLogger(__name__)


class RateLimited(Exception):
    pass


@dataclass
class BatchResult:
    accepted: list[dict] = field(default_factory=list)
    rejected: list[dict] = field(default_factory=list)


class RateLimiter:
    def __init__(self, rate: float, burst: int) -> None:
        self.rate = rate
        self.burst = burst
        self._buckets: dict[str, tuple[float, float]] = {}

    def allow(self, key: str, now: float | None = None) -> bool:
        moment = time.monotonic() if now is None else now
        tokens, updated = self._buckets.get(key, (float(self.burst), moment))
        tokens = min(float(self.burst), tokens + (moment - updated) * self.rate)
        if tokens < 1:
            self._buckets[key] = (tokens, moment)
            return False
        self._buckets[key] = (tokens - 1, moment)
        return True


class NullDedup:
    async def is_seen(self, vehicle_id: str, observation_id: str) -> bool:
        del vehicle_id, observation_id
        return False

    async def mark(self, vehicle_id: str, observation_id: str) -> None:
        del vehicle_id, observation_id

    async def clear(self) -> None:
        return None


class MemoryDedup:
    def __init__(self) -> None:
        self.seen: set[tuple[str, str]] = set()

    async def is_seen(self, vehicle_id: str, observation_id: str) -> bool:
        return (vehicle_id, observation_id) in self.seen

    async def mark(self, vehicle_id: str, observation_id: str) -> None:
        self.seen.add((vehicle_id, observation_id))

    async def clear(self) -> None:
        self.seen.clear()


class RedisDedup:
    def __init__(self, client, ttl_seconds: int) -> None:
        self._client = client
        self._ttl = ttl_seconds

    def _key(self, vehicle_id: str, observation_id: str) -> str:
        return f"obs-seen:{vehicle_id}:{observation_id}"

    async def is_seen(self, vehicle_id: str, observation_id: str) -> bool:
        return bool(await self._client.exists(self._key(vehicle_id, observation_id)))

    async def mark(self, vehicle_id: str, observation_id: str) -> None:
        await self._client.set(self._key(vehicle_id, observation_id), "1", ex=self._ttl)

    async def clear(self) -> None:
        keys: list[str] = []
        async for key in self._client.scan_iter(match="obs-seen:*", count=200):
            keys.append(key)
            if len(keys) >= 200:
                await self._client.delete(*keys)
                keys = []
        if keys:
            await self._client.delete(*keys)


class IngestService:
    """Authenticate is the caller's job. This service never reads a vehicle id from a body."""

    def __init__(self, broker, dedup, settings: Settings, limiter: RateLimiter | None = None) -> None:
        self._broker = broker
        self._dedup = dedup
        self._settings = settings
        self._limiter = limiter or RateLimiter(settings.rate_per_second, settings.rate_burst)

    async def submit(self, vehicle_id: str, observations: list[Observation]) -> BatchResult:
        started = time.perf_counter()
        if not self._limiter.allow(vehicle_id):
            raise RateLimited(vehicle_id)
        result = BatchResult()
        pending: list[Observation] = []
        for observation in observations:
            if await self._dedup.is_seen(vehicle_id, observation.observation_id):
                result.accepted.append(
                    {"observation_id": observation.observation_id, "status": "duplicate"}
                )
                OBSERVATIONS.labels(result="duplicate").inc()
                continue
            reason = time_rejection(
                observation.captured_at,
                observation.received_at,
                skew_seconds=self._settings.clock_skew_seconds,
                max_age_seconds=self._settings.max_age_seconds,
            )
            if reason:
                result.rejected.append(
                    {"observation_id": observation.observation_id, "reason": reason}
                )
                OBSERVATIONS.labels(result=reason).inc()
                continue
            pending.append(observation)
        for observation in pending:
            # Mark only after the broker confirms. A lost response can be retried safely.
            await self._broker.publish(
                RAW,
                vehicle_id,
                dump_observation(observation),
                {"trace_id": observation.trace_id},
            )
            try:
                await self._dedup.mark(vehicle_id, observation.observation_id)
            except Exception:
                log.warning("dedup mark failed for %s", observation.observation_id, exc_info=True)
            result.accepted.append({"observation_id": observation.observation_id, "status": "stored"})
            OBSERVATIONS.labels(result="accepted").inc()
        INGEST_SECONDS.observe(time.perf_counter() - started)
        return result


__all__ = ["BrokerUnavailable"]
