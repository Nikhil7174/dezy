import asyncio
import logging
from datetime import datetime, timezone

from mapping.config import Settings
from mapping.domain.validation import time_rejection
from mapping.geo.matching import choose_segment
from mapping.messaging.kafka import consumer, ensure_topics, retry
from mapping.messaging.topics import CHANGES, DLQ, MATCHED, RAW
from mapping.metrics import DLQ as DLQ_METRIC
from mapping.metrics import OUTBOX_UNPUBLISHED, PROCESSED
from mapping.services.correlator import apply_matched, sweep_once
from mapping.services.messages import dump_matched, load_matched, load_observation

log = logging.getLogger(__name__)


def _now() -> datetime:
    return datetime.now(timezone.utc)


async def handle_raw(value: dict, *, segments, fixes, broker, settings: Settings) -> str:
    observation = load_observation(value)
    reason = time_rejection(
        observation.captured_at,
        _now(),
        skew_seconds=settings.clock_skew_seconds,
        max_age_seconds=settings.max_age_seconds,
    )
    if reason is None:
        reason = await fixes.evaluate(observation, settings.max_speed_kph)
    if reason is None:
        candidates = await segments.near(observation.lat, observation.lng, 80)
        match, reason = choose_segment(
            observation.lat,
            observation.lng,
            observation.heading_deg,
            observation.accuracy_m,
            candidates,
            max_accuracy_m=settings.max_accuracy_m,
        )
    else:
        match = None
    if match is None:
        await broker.publish(
            DLQ,
            observation.vehicle_id,
            {"stage": "matcher", "reason": reason, "observation": value},
            {"trace_id": observation.trace_id},
        )
        DLQ_METRIC.labels(stage="matcher").inc()
        PROCESSED.labels(stage="matcher", result="rejected").inc()
        return "rejected"
    from mapping.domain.models import MatchedObservation

    matched = MatchedObservation(observation=observation, match=match)
    await broker.publish(
        MATCHED,
        match.segment_id,
        dump_matched(matched),
        {"trace_id": observation.trace_id},
    )
    PROCESSED.labels(stage="matcher", result="matched").inc()
    return "matched"


async def handle_matched(value: dict, *, store, segments, settings: Settings) -> dict:
    matched = load_matched(value)
    segment = await segments.get(matched.match.segment_id)
    if segment is None:
        PROCESSED.labels(stage="correlator", result="unknown_segment").inc()
        return {"status": "unknown_segment"}
    result = await apply_matched(
        store,
        matched,
        segment,
        _now(),
        resolution=settings.h3_resolution,
        rule_version=settings.rule_version,
    )
    PROCESSED.labels(stage="correlator", result=result["status"]).inc()
    return result


async def publish_outbox(store, broker, *, limit: int = 100) -> int:
    rows = await store.unpublished(limit)
    OUTBOX_UNPUBLISHED.set(await store.unpublished_count())
    published = 0
    for row in rows:
        await broker.publish(CHANGES, row.cell, row.payload, {"trace_id": row.payload.get("trace_id", "")})
        await store.mark_published(row.event_id, _now())
        published += 1
    if published:
        OUTBOX_UNPUBLISHED.set(await store.unpublished_count())
    return published


async def run_worker(settings: Settings) -> None:
    from mapping.messaging.kafka import KafkaBroker
    from mapping.storage.fixes import PostgresFixes
    from mapping.storage.postgres import PostgresMapStore
    from mapping.storage.segments import PostgresSegmentIndex

    pool, store = await retry(lambda: PostgresMapStore.connect(settings.database_url), "postgres")
    broker = KafkaBroker(settings.kafka_brokers)
    await retry(broker.start, "redpanda")
    await retry(lambda: ensure_topics(settings.kafka_brokers, settings.topic_partitions), "topics")
    segments = PostgresSegmentIndex(pool)
    fixes = PostgresFixes(pool)
    log.info("worker started")
    try:
        async with asyncio.TaskGroup() as group:
            group.create_task(_consume(settings, RAW, "matcher", lambda value: handle_raw(
                value, segments=segments, fixes=fixes, broker=broker, settings=settings
            )))
            group.create_task(_consume(settings, MATCHED, "correlator", lambda value: handle_matched(
                value, store=store, segments=segments, settings=settings
            )))
            group.create_task(_relay_loop(store, broker))
            group.create_task(_sweep_loop(store, settings))
    finally:
        await broker.close()
        await pool.close()


async def _consume(settings: Settings, topic: str, group: str, handler) -> None:
    client = consumer(settings.kafka_brokers, topic, group)
    await client.start()
    log.info("consuming %s as %s", topic, group)
    try:
        async for message in client:
            for attempt in range(5):
                try:
                    await handler(message.value)
                    break
                except asyncio.CancelledError:
                    raise
                except Exception:
                    log.exception("%s failed on offset %s attempt %s", group, message.offset, attempt + 1)
                    if attempt == 4:
                        await _poison(settings, topic, message)
                    else:
                        await asyncio.sleep(0.2 * (attempt + 1))
            await client.commit()
    finally:
        await client.stop()


async def _poison(settings: Settings, topic: str, message) -> None:
    from mapping.messaging.kafka import KafkaBroker

    # A fresh producer keeps a poison payload from wedging the shared one if it is the thing that failed.
    broker = KafkaBroker(settings.kafka_brokers)
    await broker.start()
    try:
        await broker.publish(
            DLQ,
            message.key or topic,
            {"stage": topic, "reason": "poison", "value": message.value},
        )
    finally:
        await broker.close()
    DLQ_METRIC.labels(stage=topic).inc()


async def _relay_loop(store, broker) -> None:
    while True:
        try:
            count = await publish_outbox(store, broker)
            await asyncio.sleep(0.2 if count else 0.5)
        except asyncio.CancelledError:
            raise
        except Exception:
            log.exception("outbox relay failed")
            await asyncio.sleep(1)


async def _sweep_loop(store, settings: Settings) -> None:
    while True:
        try:
            changed = await sweep_once(store, _now(), rule_version=settings.rule_version)
            if changed:
                log.info("sweeper updated %s features", changed)
        except asyncio.CancelledError:
            raise
        except Exception:
            log.exception("sweeper failed")
        await asyncio.sleep(settings.sweeper_interval_seconds)
