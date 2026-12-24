import asyncio
import logging
from datetime import datetime, timezone

from mapping.demo.script import Wave, build_scenario, scenario_names
from mapping.domain.models import Observation
from mapping.ids import new_id

log = logging.getLogger(__name__)

__all__ = ["scenario_names", "start_scenario"]


async def start_scenario(app, name: str, wave: int | None = None) -> None:
    try:
        now = datetime.now(timezone.utc)
        await play(app.state.ingest, app.state.store, build_scenario(name, now, wave))
        log.info("demo scenario %s finished", name)
    except Exception:
        log.exception("demo scenario %s failed", name)


async def play(ingest, store, waves: tuple[Wave, ...]) -> None:
    started = {feature.feature_id: feature.state for feature in await store.list_features()}
    for wave in waves:
        for step in wave.steps:
            observation = Observation(
                observation_id=step.observation_id,
                vehicle_id=step.vehicle_id,
                type=step.type,
                action=step.action,
                captured_at=step.captured_at,
                received_at=datetime.now(timezone.utc),
                lat=step.lat,
                lng=step.lng,
                accuracy_m=step.accuracy_m,
                heading_deg=step.heading_deg,
                detection_confidence=step.detection_confidence,
                lane=1,
                trace_id=new_id("trace"),
            )
            await ingest.submit(step.vehicle_id, [observation])
            await _wait_processed(store, step.vehicle_id, step.observation_id)
            if step.pause:
                await asyncio.sleep(step.pause)
        if wave.until and wave.lng is not None:
            await _wait(store, started, wave.lng, wave.until)


async def _wait_processed(store, vehicle_id: str, observation_id: str, timeout: float = 20) -> None:
    deadline = asyncio.get_running_loop().time() + timeout
    while asyncio.get_running_loop().time() < deadline:
        if await store.has_observation(vehicle_id, observation_id):
            return
        await asyncio.sleep(0.1)
    raise TimeoutError(f"observation {observation_id} was not stored")


async def _wait(store, started: dict[str, str], lng: float, state: str, timeout: float = 20) -> None:
    deadline = asyncio.get_running_loop().time() + timeout
    while asyncio.get_running_loop().time() < deadline:
        features = await store.list_features()
        if _satisfied(features, started, lng, state):
            return
        await asyncio.sleep(0.2)
    raise TimeoutError(f"timed out waiting for {state} near {lng}")


def _satisfied(features, started: dict[str, str], lng: float, state: str) -> bool:
    for feature in features:
        if abs(feature.lng - lng) > 0.00025 or feature.state != state:
            continue
        # A previous drive-through already left a RETIRED feature here.
        # A new run has to retire a feature that was not retired at the start.
        if state == "RETIRED" and started.get(feature.feature_id) == "RETIRED":
            continue
        return True
    return False
