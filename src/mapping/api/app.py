import asyncio
import logging
from contextlib import asynccontextmanager, suppress
from datetime import datetime, timezone
from uuid import uuid4

from fastapi import FastAPI, Header, HTTPException, Query, WebSocket, WebSocketDisconnect
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import JSONResponse, Response
from prometheus_client import CONTENT_TYPE_LATEST, generate_latest
from pydantic import ValidationError

from mapping.api.hub import Connection, Hub
from mapping.api.schemas import BatchIn, observation_model, parse_observation
from mapping.config import Settings, get_settings
from mapping.demo.player import scenario_names, start_scenario
from mapping.domain.models import feature_snapshot
from mapping.geo.cells import cells_for_points
from mapping.geo.demo_graph import demo_segments
from mapping.ids import new_id
from mapping.messaging.memory import BrokerUnavailable, MemoryBroker
from mapping.messaging.topics import CHANGES
from mapping.services.ingest import IngestService, NullDedup, RateLimited
from mapping.storage.memory import MemoryMapStore
from mapping.storage.segments import MemorySegmentIndex

log = logging.getLogger(__name__)


def create_app(
    settings: Settings | None = None,
    *,
    store=None,
    broker=None,
    segments=None,
) -> FastAPI:
    settings = settings or get_settings()

    @asynccontextmanager
    async def lifespan(app: FastAPI):
        await _start(app)
        yield
        await _stop(app)

    app = FastAPI(title="Mapping platform", version="0.1.0", lifespan=lifespan)
    app.add_middleware(
        CORSMiddleware,
        allow_origins=["http://127.0.0.1:5173", "http://localhost:5173"],
        allow_methods=["*"],
        allow_headers=["*"],
    )
    app.state.settings = settings
    app.state.store_override = store
    app.state.broker_override = broker
    app.state.segments_override = segments
    _routes(app)
    return app


async def _start(app: FastAPI) -> None:
    settings: Settings = app.state.settings
    app.state.hub = Hub()
    app.state.tasks = []
    if app.state.store_override is not None:
        app.state.store = app.state.store_override
        app.state.segments = app.state.segments_override or MemorySegmentIndex(demo_segments())
        app.state.db_pool = None
    elif settings.store == "memory":
        app.state.store = MemoryMapStore()
        app.state.segments = MemorySegmentIndex(demo_segments())
        app.state.db_pool = None
    else:
        from mapping.storage.postgres import PostgresMapStore
        from mapping.storage.segments import PostgresSegmentIndex

        pool, store = await PostgresMapStore.connect(settings.database_url)
        app.state.db_pool = pool
        app.state.store = store
        app.state.segments = PostgresSegmentIndex(pool)

    if app.state.broker_override is not None:
        app.state.broker = app.state.broker_override
    elif settings.broker == "memory":
        app.state.broker = MemoryBroker()
    else:
        from mapping.messaging.kafka import KafkaBroker, ensure_topics

        await ensure_topics(settings.kafka_brokers, settings.topic_partitions)
        broker = KafkaBroker(settings.kafka_brokers)
        await broker.start()
        app.state.broker = broker
        task = asyncio.create_task(_change_loop(app, settings))
        app.state.tasks.append(task)

    dedup = await _dedup(settings) if settings.store == "postgres" else NullDedup()
    app.state.dedup = dedup
    app.state.ingest = IngestService(app.state.broker, dedup, settings)
    log.info("api ready store=%s broker=%s", settings.store, settings.broker)


async def _dedup(settings: Settings):
    from redis.asyncio import Redis

    from mapping.services.ingest import RedisDedup

    client = Redis.from_url(settings.redis_url, decode_responses=True)
    try:
        await client.ping()
    except Exception:
        log.warning("redis unavailable; early dedup disabled")
        await client.aclose()
        return NullDedup()
    return RedisDedup(client, settings.dedup_ttl_seconds)


async def _stop(app: FastAPI) -> None:
    for task in app.state.tasks:
        task.cancel()
    for task in app.state.tasks:
        with suppress(asyncio.CancelledError):
            await task
    broker = getattr(app.state, "broker", None)
    if broker is not None and hasattr(broker, "close"):
        await broker.close()
    pool = getattr(app.state, "db_pool", None)
    if pool is not None:
        await pool.close()
    dedup = getattr(app.state, "dedup", None)
    client = getattr(dedup, "_client", None)
    if client is not None:
        await client.aclose()


async def _change_loop(app: FastAPI, settings: Settings) -> None:
    from mapping.messaging.kafka import consumer

    group = f"gateway-{settings.instance_id or uuid4().hex[:8]}"
    while True:
        client = consumer(settings.kafka_brokers, CHANGES, group)
        try:
            await client.start()
            async for message in client:
                payload = message.value
                app.state.hub.broadcast(
                    payload["cell"],
                    {
                        "type": "change",
                        "cell": payload["cell"],
                        "seq": payload["seq"],
                        "reason": payload.get("reason"),
                        "trace_id": payload.get("trace_id"),
                        "feature": payload["feature"],
                    },
                )
                await client.commit()
        except asyncio.CancelledError:
            raise
        except Exception:
            log.exception("change stream interrupted")
            await asyncio.sleep(2)
        finally:
            with suppress(Exception):
                await client.stop()


def _routes(app: FastAPI) -> None:
    @app.get("/")
    async def root():
        return {"service": "mapping", "docs": "/docs", "health": "/health"}

    @app.get("/health")
    async def health():
        db_ok = True
        store = app.state.store
        if hasattr(store, "ping"):
            db_ok = await store.ping()
        broker_ok = app.state.broker is not None
        body = {
            "status": "ok" if db_ok and broker_ok else "degraded",
            "db": "ok" if db_ok else "down",
            "broker": "ok" if broker_ok else "down",
        }
        return JSONResponse(body, status_code=200 if body["status"] == "ok" else 503)

    @app.get("/metrics")
    async def metrics():
        return Response(generate_latest(), media_type=CONTENT_TYPE_LATEST)

    @app.post("/v1/observations:batch", status_code=202)
    async def submit_batch(
        batch: BatchIn,
        cert_cn: str | None = Header(default=None, alias="X-Client-Cert-CN"),
        trace_header: str | None = Header(default=None, alias="X-Trace-Id"),
    ):
        vehicle_id = _vehicle_id(cert_cn)
        trace_id = trace_header or new_id("trace")
        now = datetime.now(timezone.utc)
        observations = []
        rejected = []
        for index, raw in enumerate(batch.observations):
            observation_id = str(raw.get("observation_id") or f"invalid-{index}")
            try:
                parsed = parse_observation(raw)
            except ValidationError as exc:
                rejected.append({"observation_id": observation_id, "reason": _schema_reason(exc)})
                continue
            observations.append(
                observation_model(vehicle_id, parsed, received_at=now, trace_id=trace_id)
            )
        try:
            result = await app.state.ingest.submit(vehicle_id, observations)
        except RateLimited:
            raise HTTPException(status_code=429, detail="rate limit exceeded") from None
        except BrokerUnavailable as exc:
            raise HTTPException(status_code=503, detail="broker unavailable") from exc
        result.rejected = rejected + result.rejected
        log.info(
            "batch %s vehicle=%s accepted=%s rejected=%s trace=%s",
            batch.batch_id,
            vehicle_id,
            len(result.accepted),
            len(result.rejected),
            trace_id,
        )
        return {
            "batch_id": batch.batch_id,
            "trace_id": trace_id,
            "accepted": result.accepted,
            "rejected": result.rejected,
        }

    @app.get("/v1/map/segments")
    async def segments():
        settings: Settings = app.state.settings
        body = []
        for segment in await app.state.segments.all():
            item = segment.public()
            item["h3_cells"] = list(cells_for_points(list(segment.points), settings.h3_resolution))
            body.append(item)
        return {"segments": body}

    @app.get("/v1/map/region")
    async def region(cells: str = Query(min_length=1), include_retired: bool = Query(default=False)):
        cell_list = _cells(cells)
        data = await app.state.store.region(cell_list, include_retired=include_retired)
        return {
            "cells": cell_list,
            "sequences": data["sequences"],
            "features": [feature_snapshot(feature) for feature in data["features"]],
        }

    @app.get("/v1/map/changes")
    async def changes(cell: str = Query(min_length=1), after_seq: int = Query(ge=0)):
        page = await app.state.store.changes(cell, after_seq)
        if page["gone"]:
            return JSONResponse(
                status_code=410,
                content={"detail": "change history trimmed; take a new snapshot"},
            )
        return {"cell": cell, "changes": page["changes"], "has_more": page["has_more"]}

    @app.get("/v1/map/features/{feature_id}/history")
    async def history(
        feature_id: str,
        operator_token: str | None = Header(default=None, alias="X-Operator-Token"),
    ):
        _operator(app, operator_token)
        feature = await app.state.store.feature(feature_id)
        if feature is None:
            raise HTTPException(status_code=404, detail="feature not found")
        evidence = await app.state.store.feature_evidence(feature_id)
        rows = await app.state.store.feature_history(feature_id)
        return {
            "feature": feature_snapshot(feature),
            "history": [_json_history(row) for row in rows],
            "evidence": [_json_evidence(item) for item in evidence],
        }

    @app.websocket("/v1/map/stream")
    async def stream(websocket: WebSocket):
        await websocket.accept()
        connection = Connection()
        sender = asyncio.create_task(_send_loop(websocket, connection))
        try:
            while True:
                message = await websocket.receive_json()
                if message.get("type") == "subscribe":
                    cells = [str(cell) for cell in message.get("cells", [])][:64]
                    if not cells:
                        await websocket.send_json({"type": "error", "detail": "cells required"})
                        continue
                    app.state.hub.subscribe(connection, cells)
                    data = await app.state.store.region(cells)
                    await websocket.send_json(
                        {
                            "type": "subscribed",
                            "cells": cells,
                            "sequences": data["sequences"],
                        }
                    )
                elif message.get("type") == "unsubscribe":
                    app.state.hub.drop(connection)
                    await websocket.send_json({"type": "unsubscribed"})
        except WebSocketDisconnect:
            pass
        finally:
            app.state.hub.drop(connection)
            sender.cancel()
            with suppress(asyncio.CancelledError):
                await sender

    if app.state.settings.enable_demo:

        @app.post("/v1/demo/reset")
        async def reset_demo():
            removed = await app.state.store.clear_demo()
            dedup = getattr(app.state, "dedup", None)
            if dedup is not None and hasattr(dedup, "clear"):
                await dedup.clear()
            app.state.hub.reset_all("demo")
            return {"status": "empty", "removed": removed}

        @app.post("/v1/demo/scenarios/{name}", status_code=202)
        async def run_demo(name: str, wave: int | None = Query(default=None)):
            if name not in scenario_names():
                raise HTTPException(status_code=404, detail="unknown scenario")
            if wave is not None and (name != "drive" or wave not in (1, 2)):
                raise HTTPException(status_code=400, detail="wave must be 1 or 2 for drive")
            await start_scenario(app, name, wave)
            return {"scenario": name, "status": "finished", "wave": wave}


async def _send_loop(websocket: WebSocket, connection: Connection) -> None:
    while True:
        message = await connection.queue.get()
        await websocket.send_json(message)


def _vehicle_id(cert_cn: str | None) -> str:
    if cert_cn is None or not cert_cn.strip():
        raise HTTPException(status_code=401, detail="client certificate required")
    identity = cert_cn.strip()
    if len(identity) > 128:
        raise HTTPException(status_code=401, detail="invalid certificate subject")
    return identity


def _operator(app: FastAPI, token: str | None) -> None:
    if token != app.state.settings.operator_token:
        raise HTTPException(status_code=403, detail="operator token required")


def _cells(raw: str) -> list[str]:
    cells = [part.strip() for part in raw.split(",") if part.strip()]
    if not cells or len(cells) > 64:
        raise HTTPException(status_code=400, detail="provide 1 to 64 cells")
    return cells


def _schema_reason(exc: ValidationError) -> str:
    errors = exc.errors()
    if not errors:
        return "schema"
    return "schema:" + errors[0]["loc"][-1].__str__()


def _json_history(row: dict) -> dict:
    body = dict(row)
    created = body.get("created_at")
    if isinstance(created, datetime):
        body["created_at"] = created.isoformat()
    return body


def _json_evidence(item) -> dict:
    return {
        "vehicle_id": item.vehicle_id,
        "observation_id": item.observation_id,
        "feature_id": item.feature_id,
        "polarity": item.polarity,
        "reliability": item.reliability,
        "gps_factor": item.gps_factor,
        "captured_at": item.captured_at.isoformat(),
        "received_at": item.received_at.isoformat(),
        "applied": item.applied,
        "trace_id": item.trace_id,
    }


app = create_app()
