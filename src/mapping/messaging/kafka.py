import asyncio
import json
import logging

from aiokafka import AIOKafkaConsumer, AIOKafkaProducer
from aiokafka.admin import AIOKafkaAdminClient, NewTopic
from aiokafka.errors import TopicAlreadyExistsError

from mapping.messaging.memory import BrokerUnavailable
from mapping.messaging.topics import ALL

log = logging.getLogger(__name__)


class KafkaBroker:
    def __init__(self, brokers: str) -> None:
        self._brokers = brokers
        self._producer: AIOKafkaProducer | None = None

    async def start(self) -> None:
        producer = AIOKafkaProducer(
            bootstrap_servers=self._brokers,
            acks="all",
            enable_idempotence=True,
            request_timeout_ms=10_000,
        )
        await producer.start()
        self._producer = producer

    async def close(self) -> None:
        if self._producer is not None:
            await self._producer.stop()
            self._producer = None

    async def publish(self, topic: str, key: str, value: dict, headers: dict[str, str] | None = None) -> None:
        if self._producer is None:
            raise BrokerUnavailable("producer is not started")
        encoded_headers = [(name, header.encode()) for name, header in (headers or {}).items()]
        try:
            await self._producer.send_and_wait(
                topic,
                key=key.encode(),
                value=json.dumps(value).encode(),
                headers=encoded_headers,
            )
        except Exception as exc:
            raise BrokerUnavailable(str(exc)) from exc


def consumer(brokers: str, topic: str, group_id: str) -> AIOKafkaConsumer:
    return AIOKafkaConsumer(
        topic,
        bootstrap_servers=brokers,
        group_id=group_id,
        enable_auto_commit=False,
        auto_offset_reset="earliest",
        value_deserializer=lambda raw: json.loads(raw.decode()),
        key_deserializer=lambda raw: raw.decode() if raw else "",
    )


async def ensure_topics(brokers: str, partitions: int) -> None:
    admin = AIOKafkaAdminClient(bootstrap_servers=brokers)
    await admin.start()
    try:
        existing = set(await admin.list_topics())
        missing = [
            NewTopic(name=name, num_partitions=partitions, replication_factor=1)
            for name in ALL
            if name not in existing
        ]
        if missing:
            try:
                await admin.create_topics(missing)
            except TopicAlreadyExistsError:
                pass
            except Exception as exc:
                # The API and the worker start together and can create the same topics.
                log.info("topic create skipped: %s", exc)
            log.info("ensured topics %s", [topic.name for topic in missing])
    finally:
        await admin.close()


async def retry(action, label: str, attempts: int = 30):
    delay = 1.0
    last: Exception | None = None
    for _ in range(attempts):
        try:
            return await action()
        except Exception as exc:
            last = exc
            log.warning("%s not ready: %s", label, exc)
            await asyncio.sleep(delay)
            delay = min(delay * 1.5, 5)
    raise SystemExit(f"{label} unavailable: {last}")
