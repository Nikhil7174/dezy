from datetime import datetime, timedelta, timezone

from starlette.testclient import TestClient

from mapping.api.app import create_app
from mapping.config import Settings
from mapping.messaging.memory import BrokerUnavailable, MemoryBroker
from mapping.messaging.topics import RAW
from mapping.services.ingest import IngestService, MemoryDedup
from mapping.domain.models import Observation
from mapping.storage.memory import MemoryMapStore

NOW = datetime(2026, 12, 24, 10, 15, 30, tzinfo=timezone.utc)


def _settings() -> Settings:
    return Settings(
        store="memory",
        broker="memory",
        enable_demo=True,
        operator_token="test-token",
    )


def _payload(observation_id="obs-live-0001", **overrides):
    body = {
        "observation_id": observation_id,
        "vehicle_id": "attacker",
        "type": "ROAD_CLOSURE",
        "action": "PRESENT",
        "captured_at": NOW.isoformat().replace("+00:00", "Z"),
        "position": {"lat": 12.9716, "lng": 77.5957, "accuracy_m": 4.2},
        "heading_deg": 91,
        "detection_confidence": 0.86,
    }
    body.update(overrides)
    return {"batch_id": "b-1042", "observations": [body]}


def test_batch_uses_the_certificate_not_the_body():
    broker = MemoryBroker()
    app = create_app(_settings(), store=MemoryMapStore(), broker=broker)
    with TestClient(app) as client:
        denied = client.post("/v1/observations:batch", json=_payload())
        assert denied.status_code == 401
        accepted = client.post(
            "/v1/observations:batch",
            headers={"X-Client-Cert-CN": "veh-a"},
            json=_payload(),
        )
        assert accepted.status_code == 202
        body = accepted.json()
        assert body["accepted"][0]["status"] == "stored"
        published = broker.of(RAW)
        assert len(published) == 1
        assert published[0].key == "veh-a"
        assert published[0].value["vehicle_id"] == "veh-a"


def test_future_observations_are_rejected_and_not_published():
    broker = MemoryBroker()
    app = create_app(_settings(), store=MemoryMapStore(), broker=broker)
    future = (datetime.now(timezone.utc) + timedelta(hours=1)).isoformat()
    with TestClient(app) as client:
        response = client.post(
            "/v1/observations:batch",
            headers={"X-Client-Cert-CN": "veh-a"},
            json=_payload(captured_at=future),
        )
    assert response.status_code == 202
    assert response.json()["rejected"][0]["reason"] == "future_timestamp"
    assert broker.of(RAW) == []


def test_broker_outage_is_a_503_and_does_not_mark_the_observation_seen():
    class Down:
        async def publish(self, *args, **kwargs):
            raise BrokerUnavailable("down")

        async def close(self):
            return None

    dedup = MemoryDedup()
    app = create_app(_settings(), store=MemoryMapStore(), broker=Down())
    with TestClient(app) as client:
        app.state.ingest = IngestService(Down(), dedup, _settings())
        response = client.post(
            "/v1/observations:batch",
            headers={"X-Client-Cert-CN": "veh-a"},
            json=_payload(),
        )
        assert response.status_code == 503
        assert ("veh-a", "obs-live-0001") not in dedup.seen


def test_replay_is_deduplicated_before_a_second_publish():
    broker = MemoryBroker()
    dedup = MemoryDedup()
    app = create_app(_settings(), store=MemoryMapStore(), broker=broker)
    with TestClient(app) as client:
        app.state.ingest = IngestService(broker, dedup, _settings())
        headers = {"X-Client-Cert-CN": "veh-a"}
        first = client.post("/v1/observations:batch", headers=headers, json=_payload())
        second = client.post("/v1/observations:batch", headers=headers, json=_payload())
    assert first.json()["accepted"][0]["status"] == "stored"
    assert second.json()["accepted"][0]["status"] == "duplicate"
    assert len(broker.of(RAW)) == 1


def test_history_requires_an_operator_and_changes_report_a_gap_in_retention():
    import asyncio

    from tests.test_pipeline import _report

    store = MemoryMapStore()
    asyncio.run(_report(store, "veh-a", "obs-hist-1", "PRESENT", 77.5957, NOW))
    feature_id = next(iter(store.features))
    cell = next(iter(store.features.values())).h3_cells[0]
    app = create_app(_settings(), store=store, broker=MemoryBroker())
    with TestClient(app) as client:
        denied = client.get(f"/v1/map/features/{feature_id}/history")
        assert denied.status_code == 403
        allowed = client.get(
            f"/v1/map/features/{feature_id}/history",
            headers={"X-Operator-Token": "test-token"},
        )
        assert allowed.status_code == 200
        assert allowed.json()["history"][0]["reason"] == "created"
        assert len(allowed.json()["evidence"]) == 1
        region = client.get("/v1/map/region", params={"cells": cell})
        assert region.status_code == 200
        assert region.json()["features"][0]["feature_id"] == feature_id
        asyncio.run(_report(store, "veh-b", "obs-hist-2", "PRESENT", 77.5957, NOW))
        page = client.get("/v1/map/changes", params={"cell": cell, "after_seq": 0})
        assert page.status_code == 200
        first = min(item["seq"] for item in page.json()["changes"])
        store.trim(cell, before_seq=first + 1)
        gone = client.get("/v1/map/changes", params={"cell": cell, "after_seq": 0})
        assert gone.status_code == 410


def test_websocket_subscribe_returns_cell_sequences():
    app = create_app(_settings(), store=MemoryMapStore(), broker=MemoryBroker())
    with TestClient(app) as client:
        with client.websocket_connect("/v1/map/stream") as socket:
            socket.send_json({"type": "subscribe", "cells": ["demo-cell"]})
            message = socket.receive_json()
            assert message["type"] == "subscribed"
            assert message["sequences"]["demo-cell"] == 0


def test_demo_reset_clears_open_features_and_keeps_sequences():
    store = MemoryMapStore()
    feature = _feature()
    store.features[feature.feature_id] = feature
    store.evidence[("veh-a", "closure-veh-a")] = _evidence(feature.feature_id)
    store.cells["8960145b483ffff"] = 110
    store.history.append({"feature_id": feature.feature_id, "version": 1})
    app = create_app(_settings(), store=store, broker=MemoryBroker())
    with TestClient(app) as client:
        dedup = MemoryDedup()
        asyncio_mark(dedup)
        app.state.dedup = dedup
        reset = client.post("/v1/demo/reset")
        assert reset.status_code == 200
        assert reset.json() == {"status": "empty", "removed": 1}
        region = client.get("/v1/map/region", params={"cells": "8960145b483ffff"})
        assert region.json()["features"] == []
        assert region.json()["sequences"]["8960145b483ffff"] == 110
        assert store.evidence == {}
        assert store.history == []
        assert asyncio_seen(dedup) is False


def asyncio_mark(dedup: MemoryDedup) -> None:
    import asyncio

    asyncio.run(dedup.mark("veh-a", "closure-veh-a"))


def asyncio_seen(dedup: MemoryDedup) -> bool:
    import asyncio

    return asyncio.run(dedup.is_seen("veh-a", "closure-veh-a"))


def _feature():
    from mapping.domain.models import Feature

    return Feature(
        feature_id="feat-old",
        segment_id="s-ew-2",
        offset_m=292.56,
        direction="FORWARD",
        lane=1,
        type="ROAD_CLOSURE",
        kind="temporary",
        state="DISPUTED",
        confidence=0.45,
        score=-0.2,
        support_count=3,
        oppose_count=0,
        version=13,
        h3_cells=("8960145b483ffff",),
        lat=12.9716,
        lng=77.5957,
        expires_at=None,
        created_at=NOW,
        updated_at=NOW,
    )


def _evidence(feature_id: str):
    from mapping.domain.models import Evidence

    return Evidence(
        vehicle_id="veh-a",
        observation_id="closure-veh-a",
        feature_id=feature_id,
        polarity="support",
        reliability=0.8,
        gps_factor=1.0,
        captured_at=NOW,
        received_at=NOW,
        lat=12.9716,
        lng=77.5957,
        applied=True,
        trace_id="trace-old",
    )


def test_segments_include_the_seed_road():
    app = create_app(_settings(), store=MemoryMapStore(), broker=MemoryBroker())
    with TestClient(app) as client:
        body = client.get("/v1/map/segments").json()
    ids = {segment["segment_id"] for segment in body["segments"]}
    assert "s-ew-2" in ids
    assert body["segments"][0]["h3_cells"]
