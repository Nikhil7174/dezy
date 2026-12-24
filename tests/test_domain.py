from datetime import datetime, timedelta, timezone

import pytest

from mapping.domain.confidence import aggregate, confidence_from_score, log_odds_weight
from mapping.domain.models import Evidence
from mapping.domain.rules import rule_for
from mapping.domain.state_machine import next_state
from mapping.domain.feed import ChangeFeed
from mapping.domain.models import Feature
from mapping.domain.validation import speed_kph, time_rejection
from mapping.geo.cells import cells_for_feature
from mapping.geo.demo_graph import demo_segments
from mapping.geo.matching import choose_segment
from mapping.storage.fixes import MemoryFixes
from mapping.domain.models import Observation


NOW = datetime(2026, 12, 24, 10, 15, tzinfo=timezone.utc)


def test_log_odds_table_confidence():
    rule = rule_for("ROAD_CLOSURE")
    items = [
        _evidence(f"v{i}", f"o{i}", "support")
        for i in range(3)
    ]
    two = aggregate(items[:2], NOW, rule)
    three = aggregate(items, NOW, rule)
    assert round(two.confidence, 2) == 0.78
    assert round(three.confidence, 2) == 0.93
    opposed = aggregate(items + [_evidence("d", "od", "oppose"), _evidence("e", "oe", "oppose")], NOW, rule)
    assert round(opposed.confidence, 2) == 0.47
    retired = aggregate(items + [_evidence(v, f"x{v}", "oppose") for v in ("d", "e", "f")], NOW, rule)
    assert round(retired.confidence, 2) == 0.18
    assert round(confidence_from_score(rule.prior), 2) == 0.18
    assert log_odds_weight(0.8) == pytest.approx(1.386294361, rel=1e-6)


def test_only_latest_observation_from_each_vehicle_counts():
    rule = rule_for("ROAD_CLOSURE")
    older = _evidence("veh", "old", "support", captured=NOW - timedelta(minutes=5))
    newer = _evidence("veh", "new", "oppose", captured=NOW)
    score = aggregate([older, newer], NOW, rule)
    assert score.support_count == 0
    assert score.oppose_count == 1
    assert score.evidence_ids == ("new",)


def test_evidence_older_than_ttl_is_ignored():
    rule = rule_for("ROAD_CLOSURE")
    fresh = _evidence("a", "fresh", "support")
    stale = _evidence("b", "stale", "oppose", captured=NOW - timedelta(hours=7))
    score = aggregate([fresh, stale], NOW, rule)
    assert score.oppose_count == 0
    assert score.support_count == 1


def test_decay_halves_the_weight():
    rule = rule_for("ROAD_CLOSURE")
    fresh = aggregate([_evidence("a", "1", "support")], NOW, rule)
    aged = aggregate(
        [_evidence("a", "1", "support", captured=NOW - timedelta(seconds=rule.half_life_seconds))],
        NOW,
        rule,
    )
    fresh_lift = fresh.score - rule.prior
    aged_lift = aged.score - rule.prior
    assert aged_lift == pytest.approx(fresh_lift / 2)


def test_state_table():
    rule = rule_for("ROAD_CLOSURE")
    feature = _feature("CANDIDATE")
    two = aggregate([_evidence(f"v{i}", f"o{i}", "support") for i in range(2)], NOW, rule)
    three = aggregate([_evidence(f"v{i}", f"o{i}", "support") for i in range(3)], NOW, rule)
    assert next_state(feature, two, NOW, rule) == "CANDIDATE"
    assert next_state(feature, three, NOW, rule) == "ACTIVE"
    feature.state = "ACTIVE"
    feature.expires_at = NOW + timedelta(hours=6)
    one_against = aggregate(
        [_evidence(f"v{i}", f"o{i}", "support") for i in range(3)] + [_evidence("d", "d", "oppose")],
        NOW,
        rule,
    )
    two_against = aggregate(
        [_evidence(f"v{i}", f"o{i}", "support") for i in range(3)]
        + [_evidence(v, v, "oppose") for v in ("d", "e")],
        NOW,
        rule,
    )
    three_against = aggregate(
        [_evidence(f"v{i}", f"o{i}", "support") for i in range(3)]
        + [_evidence(v, v, "oppose") for v in ("d", "e", "f")],
        NOW,
        rule,
    )
    assert round(one_against.confidence, 2) == 0.78
    assert next_state(feature, one_against, NOW, rule) == "ACTIVE"
    feature.state = next_state(feature, two_against, NOW, rule)
    assert feature.state == "DISPUTED"
    assert next_state(feature, three_against, NOW, rule) == "RETIRED"


def test_candidate_expires_when_nobody_confirms():
    rule = rule_for("ROAD_CLOSURE")
    feature = _feature("CANDIDATE")
    score = aggregate([_evidence("a", "1", "support")], NOW, rule)
    later = feature.created_at + timedelta(seconds=rule.candidate_timeout_seconds + 1)
    assert next_state(feature, score, later, rule) == "EXPIRED"


def test_eastbound_closure_does_not_snap_to_the_cross_street():
    match, reason = choose_segment(12.9716, 77.5946, 90, 4.2, demo_segments(), max_accuracy_m=40)
    assert reason is None
    assert match is not None
    assert match.segment_id == "s-ew-2"
    assert match.direction == "FORWARD"


def test_northbound_trace_uses_the_cross_street():
    match, reason = choose_segment(12.9716, 77.5946, 0, 4.2, demo_segments(), max_accuracy_m=40)
    assert reason is None
    assert match is not None
    assert match.segment_id.startswith("s-ns")
    assert match.direction == "FORWARD"


def test_poor_gps_and_off_road_are_rejected():
    _, poor = choose_segment(12.9716, 77.5946, 90, 80, demo_segments(), max_accuracy_m=40)
    assert poor == "poor_gps"
    _, off = choose_segment(12.9800, 77.6100, 90, 4, demo_segments(), max_accuracy_m=40)
    assert off == "off_road"


def test_future_timestamp_and_impossible_speed():
    assert time_rejection(NOW + timedelta(minutes=5), NOW, skew_seconds=120, max_age_seconds=86400) == "future_timestamp"
    assert time_rejection(NOW + timedelta(seconds=10), NOW, skew_seconds=120, max_age_seconds=86400) is None
    assert speed_kph(12.9716, 77.59, NOW, 12.9816, 77.59, NOW + timedelta(seconds=1)) > 200


@pytest.mark.asyncio
async def test_speed_check_ignores_a_late_fix():
    fixes = MemoryFixes()
    first = _observation("veh", "1", NOW, 12.9716, 77.5946)
    late = _observation("veh", "0", NOW - timedelta(minutes=1), 13.2, 77.6)
    assert await fixes.evaluate(first, 200) is None
    assert await fixes.evaluate(late, 200) is None
    jump = _observation("veh", "2", NOW + timedelta(seconds=1), 12.99, 77.5946)
    assert await fixes.evaluate(jump, 200) == "impossible_speed"


def test_cells_cover_the_feature_and_are_sorted():
    segment = next(segment for segment in demo_segments() if segment.segment_id == "s-ew-2")
    cells = cells_for_feature(12.9716, 77.5950, segment.points, 9)
    assert cells == tuple(sorted(cells))
    assert len(cells) >= 1


def test_feed_ignores_duplicates_and_reports_gaps():
    feed = ChangeFeed()
    feed.install_snapshot([], {"cell": 0})
    feature = {"feature_id": "feat_1", "state": "ACTIVE"}
    assert feed.apply({"cell": "cell", "seq": 1, "feature": feature}) == "applied"
    assert feed.apply({"cell": "cell", "seq": 1, "feature": feature}) == "duplicate"
    assert feed.apply({"cell": "cell", "seq": 3, "feature": feature}) == "gap"
    assert "feat_1" in feed.features
    retired = dict(feature, state="RETIRED")
    follower = ChangeFeed()
    follower.install_snapshot([feature], {"cell": 1})
    assert follower.apply({"cell": "cell", "seq": 2, "feature": retired}) == "applied"
    assert "feat_1" not in follower.features


def _evidence(vehicle, observation_id, polarity, captured=NOW):
    return Evidence(
        vehicle_id=vehicle,
        observation_id=observation_id,
        feature_id="feat",
        polarity=polarity,
        reliability=0.8,
        gps_factor=1,
        captured_at=captured,
        received_at=captured,
        lat=12.9716,
        lng=77.5957,
        applied=True,
        trace_id="trace",
    )


def _feature(state: str) -> Feature:
    return Feature(
        feature_id="feat",
        segment_id="s-ew-2",
        offset_m=10,
        direction="FORWARD",
        lane=1,
        type="ROAD_CLOSURE",
        kind="temporary",
        state=state,
        confidence=0.5,
        score=0,
        support_count=1,
        oppose_count=0,
        version=1,
        h3_cells=("cell",),
        lat=12.9716,
        lng=77.5957,
        expires_at=NOW + timedelta(hours=6),
        created_at=NOW,
        updated_at=NOW,
    )


def _observation(vehicle, observation_id, captured, lat, lng) -> Observation:
    return Observation(
        observation_id=observation_id,
        vehicle_id=vehicle,
        type="ROAD_CLOSURE",
        action="PRESENT",
        captured_at=captured,
        received_at=captured,
        lat=lat,
        lng=lng,
        accuracy_m=4,
        heading_deg=90,
        detection_confidence=0.8,
        lane=1,
        trace_id="trace",
    )
