import asyncio
import json
import time
from datetime import datetime, timezone

import httpx
import websockets

from mapping.demo.script import ANCHORS, scenario_names


class DemoFailed(RuntimeError):
    pass


async def run_demo(name: str, base_url: str, operator_token: str) -> None:
    names = scenario_names() if name == "all" else (name,)
    if name not in (*scenario_names(), "all"):
        raise DemoFailed(f"unknown scenario {name}. Choose from: {', '.join(scenario_names())}, all")
    async with httpx.AsyncClient(base_url=base_url, timeout=30) as client:
        try:
            health = await client.get("/health")
        except httpx.ConnectError as exc:
            raise DemoFailed("API is not running. Start infrastructure, migrate, then `uv run mapping-dev`.") from exc
        if health.status_code >= 500:
            raise DemoFailed(f"API is unhealthy: {health.text}")
        cells = await _cells(client)
        for item in names:
            await _run_one(client, base_url, item, cells, operator_token)
            print(f"pass  {item}")


async def _run_one(client: httpx.AsyncClient, base_url: str, name: str, cells: list[str], token: str) -> None:
    cursors = await _cursors(client, cells)
    seen: list[dict] = []
    socket_task = asyncio.create_task(_listen(base_url, cells, seen))
    await asyncio.sleep(0.2)
    response = await client.post(f"/v1/demo/scenarios/{name}")
    if response.status_code != 202:
        socket_task.cancel()
        raise DemoFailed(f"{name} was rejected: {response.status_code} {response.text}")
    try:
        if name == "closure":
            await _expect_push_or_existing(client, cells, cursors, seen, ANCHORS["closure"][1], "ACTIVE")
        elif name == "drive":
            await _expect_states(client, cells, cursors, ANCHORS["drive"][1], ("ACTIVE", "DISPUTED", "RETIRED"))
        elif name == "late":
            try:
                found = await _collect(
                    client,
                    cells,
                    cursors,
                    timeout=20,
                    predicate=lambda events: "ACTIVE" in _states(events, ANCHORS["late"][1]),
                )
            except DemoFailed:
                found = []
            if "ACTIVE" not in _states(found, ANCHORS["late"][1]):
                await _expect_region(client, cells, ANCHORS["late"][1], "ACTIVE")
            await asyncio.sleep(0.4)
            found.extend(await _collect(client, cells, cursors, timeout=0.4))
            if _states(found, ANCHORS["late"][1]) & {"DISPUTED", "RETIRED"}:
                raise DemoFailed("late absence changed current state")
            await _expect_region(client, cells, ANCHORS["late"][1], "ACTIVE")
        elif name == "duplicate":
            feature = await _expect_region(client, cells, ANCHORS["duplicate"][1], "CANDIDATE")
            evidence = await _evidence(client, feature["feature_id"], token)
            if len(evidence) != 1 or feature["support_count"] != 1:
                raise DemoFailed("duplicate batch was counted more than once")
        elif name == "single":
            feature = await _expect_region(client, cells, ANCHORS["single"][1], "CANDIDATE")
            evidence = await _evidence(client, feature["feature_id"], token)
            if feature["support_count"] != 1 or len(evidence) != 5:
                raise DemoFailed(
                    f"one vehicle confirmed itself: support={feature['support_count']} evidence={len(evidence)}"
                )
        else:
            raise DemoFailed(name)
    finally:
        socket_task.cancel()
        with contextlib_suppress():
            await socket_task


async def _expect_push_or_existing(client, cells, cursors, seen, lng, state) -> None:
    try:
        await _expect_states(client, cells, cursors, lng, (state,))
    except DemoFailed:
        region = await _region(client, cells)
        if any(feature["state"] == state for feature in _near(region["features"], lng)):
            print("  already active from an earlier run; retries were deduplicated")
            return
        raise
    deadline = time.monotonic() + 5
    while time.monotonic() < deadline:
        if any(
            event.get("type") == "change"
            and event["feature"]["state"] == state
            and abs(event["feature"]["position"]["lng"] - lng) < 0.00025
            for event in seen
        ):
            return
        await asyncio.sleep(0.1)
    raise DemoFailed("change log reached the subscriber feed, but the websocket push did not")


async def _expect_states(client, cells, cursors, lng, states: tuple[str, ...]) -> None:
    found: list[dict] = []

    def ready(events: list[dict]) -> bool:
        observed = _states(events, lng)
        return all(state in observed for state in states)

    found = await _collect(client, cells, cursors, timeout=25, predicate=ready)
    if not ready(found):
        raise DemoFailed(f"did not observe {states} near {lng}; saw {_states(found, lng) or 'nothing'}")


async def _expect_region(client, cells, lng, state) -> dict:
    deadline = time.monotonic() + 20
    while time.monotonic() < deadline:
        body = await _region(client, cells)
        for feature in _near(body["features"], lng):
            if feature["state"] == state:
                return feature
        await asyncio.sleep(0.25)
    raise DemoFailed(f"region did not show {state} near {lng}")


async def _collect(client, cells, cursors, timeout: float, predicate=None) -> list[dict]:
    found: list[dict] = []
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        for cell in cells:
            response = await client.get("/v1/map/changes", params={"cell": cell, "after_seq": cursors[cell]})
            if response.status_code == 410:
                raise DemoFailed("change history was trimmed; take a new snapshot")
            response.raise_for_status()
            for change in response.json()["changes"]:
                found.append(change)
                cursors[cell] = change["seq"]
        if predicate and predicate(found):
            return found
        await asyncio.sleep(0.25)
    return found


async def _listen(base_url: str, cells: list[str], sink: list[dict]) -> None:
    scheme = "wss" if base_url.startswith("https") else "ws"
    host = base_url.split("://", 1)[1]
    try:
        async with websockets.connect(f"{scheme}://{host}/v1/map/stream") as socket:
            await socket.send(json.dumps({"type": "subscribe", "cells": cells}))
            while True:
                sink.append(json.loads(await socket.recv()))
    except asyncio.CancelledError:
        raise
    except Exception:
        return


async def _cells(client: httpx.AsyncClient) -> list[str]:
    response = await client.get("/v1/map/segments")
    response.raise_for_status()
    cells: list[str] = []
    for segment in response.json()["segments"]:
        for cell in segment["h3_cells"]:
            if cell not in cells:
                cells.append(cell)
    if not cells:
        raise DemoFailed("the road graph is empty. Run mapping-migrate against Postgres.")
    return cells


async def _cursors(client, cells) -> dict[str, int]:
    body = await _region(client, cells)
    return {cell: int(body["sequences"].get(cell, 0)) for cell in cells}


async def _region(client, cells) -> dict:
    response = await client.get("/v1/map/region", params={"cells": ",".join(cells)})
    response.raise_for_status()
    return response.json()


async def _evidence(client, feature_id: str, token: str) -> list[dict]:
    response = await client.get(
        f"/v1/map/features/{feature_id}/history",
        headers={"X-Operator-Token": token},
    )
    response.raise_for_status()
    return response.json()["evidence"]


def _near(features: list[dict], lng: float) -> list[dict]:
    return [feature for feature in features if abs(feature["position"]["lng"] - lng) < 0.00025]


def _states(events: list[dict], lng: float) -> set[str]:
    return {
        event["feature"]["state"]
        for event in events
        if abs(event["feature"]["position"]["lng"] - lng) < 0.00025
    }


def contextlib_suppress():
    import contextlib

    return contextlib.suppress(asyncio.CancelledError)


# Imported for the timestamp in logs when a caller wants a fresh clock.
def clock() -> datetime:
    return datetime.now(timezone.utc)
