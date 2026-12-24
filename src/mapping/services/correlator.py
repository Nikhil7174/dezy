import logging
from datetime import datetime, timezone

from mapping.domain.confidence import aggregate
from mapping.domain.models import Evidence, Feature, MatchedObservation, feature_snapshot
from mapping.domain.rules import FeatureRule, rule_for
from mapping.domain.state_machine import materially_changed, next_state, renewed_expiry
from mapping.geo.cells import cells_for_feature
from mapping.geo.segments import Segment
from mapping.ids import new_id
from mapping.metrics import STATE_CHANGES
from mapping.storage.memory import ChangeRecord, DuplicateObservation, VersionConflict

log = logging.getLogger(__name__)


def utcnow() -> datetime:
    return datetime.now(timezone.utc)


async def apply_matched(
    store,
    matched: MatchedObservation,
    segment: Segment,
    now: datetime,
    *,
    resolution: int,
    rule_version: str,
) -> dict:
    rule = rule_for(matched.observation.type)
    for _ in range(5):
        try:
            async with store.transaction() as tx:
                return await _apply(tx, matched, segment, now, rule, resolution, rule_version)
        except VersionConflict:
            continue
        except DuplicateObservation:
            return {"status": "duplicate"}
    raise RuntimeError("version conflict retries exhausted")


async def sweep_once(store, now: datetime, *, rule_version: str) -> int:
    changed = 0
    for feature_id in await store.open_ids():
        try:
            async with store.transaction() as tx:
                feature = await tx.lock_feature(feature_id)
                if feature is None or feature.state not in ("CANDIDATE", "ACTIVE", "DISPUTED"):
                    continue
                rule = rule_for(feature.type)
                evidence = await tx.latest_evidence(feature.feature_id)
                score = aggregate(evidence, now, rule)
                new_state = next_state(feature, score, now, rule)
                if not materially_changed(feature, new_state, score):
                    continue
                await _save_existing(
                    tx,
                    feature,
                    score,
                    new_state,
                    feature.expires_at,
                    now,
                    "sweep",
                    "sweeper",
                    rule_version,
                )
                changed += 1
        except VersionConflict:
            continue
    return changed


async def _apply(tx, matched: MatchedObservation, segment: Segment, now, rule: FeatureRule, resolution: int, rule_version: str) -> dict:
    observation = matched.observation
    if await tx.evidence_exists(observation.vehicle_id, observation.observation_id):
        return {"status": "duplicate"}

    age = (now - observation.captured_at).total_seconds()
    if rule.ttl_seconds is not None and age > rule.ttl_seconds:
        await _insert_required(tx, _evidence(observation, matched, applied=False, feature_id=None))
        return {"status": "archived"}

    feature = await tx.find_feature(
        segment_id=matched.match.segment_id,
        feature_type=observation.type,
        direction=matched.match.direction,
        lane=observation.lane,
        offset_m=matched.match.offset_m,
        distance_m=rule.match_distance_m,
    )
    if feature is None and observation.action != "PRESENT":
        # Absence is only meaningful against a feature the map already tracks.
        await _insert_required(tx, _evidence(observation, matched, applied=False, feature_id=None))
        return {"status": "ignored"}

    if feature is None:
        return await _create(tx, matched, segment, now, rule, resolution, rule_version)

    evidence = await tx.latest_evidence(feature.feature_id)
    incoming = _evidence(observation, matched, applied=True, feature_id=feature.feature_id)
    scored_items = [*evidence, incoming]
    score = aggregate(scored_items, now, rule)
    new_state = next_state(feature, score, now, rule)
    expires = renewed_expiry(scored_items, rule, feature.expires_at)
    if not materially_changed(feature, new_state, score):
        await _insert_required(tx, incoming)
        await tx.touch(feature.feature_id, expires, now)
        return {"status": "stored", "feature_id": feature.feature_id, "state": feature.state}

    reason = "state_changed" if new_state != feature.state else "evidence"
    saved = await _save_existing(
        tx, feature, score, new_state, expires, now, reason, observation.trace_id, rule_version
    )
    await _insert_required(tx, incoming)
    return {"status": reason, "feature_id": saved.feature_id, "state": saved.state}


async def _create(tx, matched, segment, now, rule, resolution, rule_version) -> dict:
    observation = matched.observation
    incoming = _evidence(observation, matched, applied=True, feature_id=None)
    score = aggregate([incoming], now, rule)
    cells = cells_for_feature(matched.match.lat, matched.match.lng, segment.points, resolution)
    feature = Feature(
        feature_id=new_id("feat"),
        segment_id=matched.match.segment_id,
        offset_m=matched.match.offset_m,
        direction=matched.match.direction,
        lane=observation.lane,
        type=observation.type,
        kind=rule.kind,
        state="CANDIDATE",
        confidence=score.confidence,
        score=score.score,
        support_count=score.support_count,
        oppose_count=score.oppose_count,
        version=1,
        h3_cells=cells,
        lat=matched.match.lat,
        lng=matched.match.lng,
        expires_at=None,
        created_at=now,
        updated_at=now,
    )
    feature.expires_at = renewed_expiry([incoming], rule, None)
    feature.state = next_state(feature, score, now, rule)
    incoming = _evidence(observation, matched, applied=True, feature_id=feature.feature_id)
    await tx.insert_feature(feature)
    await _insert_required(tx, incoming)
    await _emit(tx, None, feature, score.evidence_ids, "created", observation.trace_id, rule_version, now)
    STATE_CHANGES.labels(state=feature.state).inc()
    log.info(
        "feature %s created state=%s confidence=%.3f trace=%s",
        feature.feature_id,
        feature.state,
        feature.confidence,
        observation.trace_id,
    )
    return {"status": "created", "feature_id": feature.feature_id, "state": feature.state}


async def _save_existing(tx, feature, score, new_state, expires, now, reason, trace_id, rule_version) -> Feature:
    previous = feature_snapshot(feature)
    old_state = feature.state
    expected = feature.version
    feature.state = new_state
    feature.confidence = score.confidence
    feature.score = score.score
    feature.support_count = score.support_count
    feature.oppose_count = score.oppose_count
    feature.expires_at = expires
    feature.updated_at = now
    feature.version = expected + 1
    if not await tx.update_feature(feature, expected):
        raise VersionConflict(feature.feature_id)
    await _emit(tx, previous, feature, score.evidence_ids, reason, trace_id, rule_version, now)
    if new_state != old_state:
        STATE_CHANGES.labels(state=new_state).inc()
        log.info(
            "feature %s %s -> %s confidence=%.3f trace=%s",
            feature.feature_id,
            old_state,
            new_state,
            feature.confidence,
            trace_id,
        )
    return feature


async def _emit(tx, previous, feature: Feature, evidence_ids, reason: str, trace_id: str, rule_version: str, now: datetime) -> None:
    snapshot = feature_snapshot(feature)
    await tx.add_history(
        {
            "feature_id": feature.feature_id,
            "version": feature.version,
            "old_value": previous,
            "new_value": snapshot,
            "reason": reason,
            "evidence_ids": list(evidence_ids),
            "rule_version": rule_version,
            "trace_id": trace_id,
            "created_at": now,
        }
    )
    for cell in feature.h3_cells:
        seq = await tx.next_seq(cell)
        event_id = new_id("evt")
        payload = {
            "event_id": event_id,
            "cell": cell,
            "seq": seq,
            "reason": reason,
            "trace_id": trace_id,
            "feature": snapshot,
        }
        await tx.add_outbox(
            ChangeRecord(
                event_id=event_id,
                cell=cell,
                seq=seq,
                payload=payload,
                created_at=now,
            )
        )


async def _insert_required(tx, evidence: Evidence) -> None:
    if not await tx.insert_evidence(evidence):
        raise DuplicateObservation(evidence.observation_id)


def _evidence(observation, matched: MatchedObservation, *, applied: bool, feature_id: str | None) -> Evidence:
    polarity = "support" if observation.action == "PRESENT" else "oppose"
    return Evidence(
        vehicle_id=observation.vehicle_id,
        observation_id=observation.observation_id,
        feature_id=feature_id,
        polarity=polarity,
        reliability=observation.detection_confidence,
        gps_factor=matched.match.gps_factor,
        captured_at=observation.captured_at,
        received_at=observation.received_at,
        lat=observation.lat,
        lng=observation.lng,
        applied=applied,
        trace_id=observation.trace_id,
    )
