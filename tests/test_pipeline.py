from datetime import datetime, timedelta, timezone

import pytest

from mapping.domain.feed import ChangeFeed
from mapping.domain.models import MatchedObservation, Observation
from mapping.geo.demo_graph import demo_segments, segment_by_id
from mapping.geo.matching import choose_segment
from mapping.services.correlator import apply_matched, sweep_once
from mapping.storage.memory import MemoryMapStore

NOW = datetime(2026, 12, 24, 10, 15, tzinfo=timezone.utc)


@pytest.mark.asyncio
async def test_three_vehicles_activate_and_a_subscriber_can_catch_up():
    store = MemoryMapStore()
    feature_id = None
    for vehicle in ("veh-a", "veh-b", "veh-c"):
        result = await _report(store, vehicle, f"closure-{vehicle}", "PRESENT", 77.5957, NOW)
        feature_id = result["feature_id"]
    feature = await store.feature(feature_id)
    assert feature.state == "ACTIVE"
    assert round(feature.confidence, 2) == 0.93
    assert feature.support_count == 3

    cell = feature.h3_cells[0]
    page = await store.changes(cell, 0)
    feed = ChangeFeed()
    feed.install_snapshot([], {cell: 0})
    for event in page["changes"]:
        assert feed.apply(event) == "applied"
    assert feed.features[feature_id]["state"] == "ACTIVE"

    # A subscriber that missed an event must not apply the newer one.
    gapped = ChangeFeed()
    gapped.install_snapshot([], {cell: 0})
    assert gapped.apply(page["changes"][0]) == "applied"
    assert gapped.apply(page["changes"][-1]) == "gap"
    rest = await store.changes(cell, page["changes"][0]["seq"])
    for event in rest["changes"]:
        assert gapped.apply(event) == "applied"
    assert gapped.features[feature_id]["state"] == "ACTIVE"


@pytest.mark.asyncio
async def test_duplicate_batch_counts_once():
    store = MemoryMapStore()
    for _ in range(10):
        await _report(store, "veh-dup", "dup-obs-1", "PRESENT", 77.5933, NOW)
    assert len(store.evidence) == 1
    feature = next(iter(store.features.values()))
    assert feature.state == "CANDIDATE"
    assert feature.version == 1
    assert feature.support_count == 1


@pytest.mark.asyncio
async def test_one_vehicle_cannot_confirm_itself():
    store = MemoryMapStore()
    for index in range(5):
        await _report(store, "veh-solo", f"single-{index}", "PRESENT", 77.5939, NOW)
    feature = next(iter(store.features.values()))
    assert feature.state == "CANDIDATE"
    assert feature.support_count == 1
    assert len(store.evidence) == 5
    assert round(feature.confidence, 2) == 0.47


@pytest.mark.asyncio
async def test_drive_through_disputes_then_retires():
    store = MemoryMapStore()
    for vehicle in ("veh-a", "veh-b", "veh-c"):
        await _report(store, vehicle, f"p-{vehicle}", "PRESENT", 77.5945, NOW)
    feature = next(iter(store.features.values()))
    assert feature.state == "ACTIVE"

    await _report(store, "veh-d", "a-d", "ABSENT", 77.5945, NOW)
    feature = await store.feature(feature.feature_id)
    assert feature.state == "ACTIVE"
    assert round(feature.confidence, 2) == 0.78

    await _report(store, "veh-e", "a-e", "ABSENT", 77.5945, NOW)
    feature = await store.feature(feature.feature_id)
    assert feature.state == "DISPUTED"
    assert round(feature.confidence, 2) == 0.47

    await _report(store, "veh-f", "a-f", "ABSENT", 77.5945, NOW)
    feature = await store.feature(feature.feature_id)
    assert feature.state == "RETIRED"
    assert round(feature.confidence, 2) == 0.18
    region = await store.region(list(feature.h3_cells))
    assert region["features"] == []


@pytest.mark.asyncio
async def test_late_absence_does_not_overwrite_a_newer_closure():
    store = MemoryMapStore()
    for vehicle in ("veh-a", "veh-b", "veh-c"):
        await _report(store, vehicle, f"late-{vehicle}", "PRESENT", 77.5951, NOW)
    feature = next(iter(store.features.values()))
    before = feature.confidence
    result = await _report(
        store,
        "veh-old",
        "late-old",
        "ABSENT",
        77.5951,
        NOW,
        captured=NOW - timedelta(days=2),
    )
    assert result["status"] == "archived"
    feature = await store.feature(feature.feature_id)
    assert feature.state == "ACTIVE"
    assert feature.confidence == before

    # An older report from the same vehicle is kept, but the newer one still scores.
    await _report(store, "veh-a", "late-a-old", "ABSENT", 77.5951, NOW, captured=NOW - timedelta(minutes=10))
    feature = await store.feature(feature.feature_id)
    assert feature.state == "ACTIVE"
    assert feature.confidence == before
    assert feature.version == 3


@pytest.mark.asyncio
async def test_crash_before_commit_replays_without_double_counting():
    store = MemoryMapStore()
    original = store.transaction
    armed = {"value": True}

    def crashing_transaction():
        inner = original()

        class Proxy:
            async def __aenter__(self):
                return await inner.__aenter__()

            async def __aexit__(self, exc_type, exc, tb):
                if armed["value"] and exc_type is None:
                    armed["value"] = False
                    await inner.__aexit__(RuntimeError, RuntimeError("killed"), None)
                    raise RuntimeError("killed")
                return await inner.__aexit__(exc_type, exc, tb)

        return Proxy()

    store.transaction = crashing_transaction
    matched, segment = _matched("veh-a", "obs-crash", "PRESENT", 77.5957, NOW)
    with pytest.raises(RuntimeError, match="killed"):
        await apply_matched(store, matched, segment, NOW, resolution=9, rule_version="rules-v1")
    assert store.features == {}
    assert store.evidence == {}

    store.transaction = original
    await apply_matched(store, matched, segment, NOW, resolution=9, rule_version="rules-v1")
    again = await apply_matched(store, matched, segment, NOW, resolution=9, rule_version="rules-v1")
    assert again["status"] == "duplicate"
    assert len(store.evidence) == 1
    assert next(iter(store.features.values())).version == 1


@pytest.mark.asyncio
async def test_sweeper_expires_an_unconfirmed_candidate():
    store = MemoryMapStore()
    await _report(store, "veh-a", "solo", "PRESENT", 77.5957, NOW)
    feature = next(iter(store.features.values()))
    later = NOW + timedelta(minutes=31)
    changed = await sweep_once(store, later, rule_version="rules-v1")
    assert changed == 1
    feature = await store.feature(feature.feature_id)
    assert feature.state == "EXPIRED"


@pytest.mark.asyncio
async def test_potholes_farther_than_the_match_distance_stay_separate():
    store = MemoryMapStore()
    await _report(store, "veh-a", "p1", "PRESENT", 77.5940, NOW, feature_type="POTHOLE")
    await _report(store, "veh-b", "p2", "PRESENT", 77.59425, NOW, feature_type="POTHOLE")
    assert len(store.features) == 2


@pytest.mark.asyncio
async def test_trimmed_change_log_returns_gone():
    store = MemoryMapStore()
    await _report(store, "veh-a", "obs-1", "PRESENT", 77.5957, NOW)
    feature = next(iter(store.features.values()))
    cell = feature.h3_cells[0]
    store.trim(cell, before_seq=1)
    # The only row was seq 1, so trimming it leaves the cell empty and readable.
    # Remove a later prefix once a second event exists.
    await _report(store, "veh-b", "obs-2", "PRESENT", 77.5957, NOW)
    page = await store.changes(cell, 0)
    assert page["gone"] is False
    first = min(event["seq"] for event in page["changes"])
    store.trim(cell, before_seq=first + 1)
    gone = await store.changes(cell, 0)
    assert gone["gone"] is True


async def _report(store, vehicle, observation_id, action, lng, now, *, captured=None, feature_type="ROAD_CLOSURE"):
    matched, segment = _matched(vehicle, observation_id, action, lng, now, captured=captured, feature_type=feature_type)
    return await apply_matched(store, matched, segment, now, resolution=9, rule_version="rules-v1")


def _matched(vehicle, observation_id, action, lng, now, *, captured=None, feature_type="ROAD_CLOSURE"):
    observation = Observation(
        observation_id=observation_id,
        vehicle_id=vehicle,
        type=feature_type,
        action=action,
        captured_at=captured or now,
        received_at=now,
        lat=12.9716,
        lng=lng,
        accuracy_m=4.2,
        heading_deg=90,
        detection_confidence=0.8,
        lane=1,
        trace_id="trace",
    )
    match, reason = choose_segment(12.9716, lng, 90, 4.2, demo_segments(), max_accuracy_m=40)
    assert match is not None, reason
    return MatchedObservation(observation, match), segment_by_id()[match.segment_id]
