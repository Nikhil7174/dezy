from dataclasses import dataclass, field


class BrokerUnavailable(RuntimeError):
    pass


@dataclass
class QueueMessage:
    topic: str
    key: str
    value: dict
    headers: dict[str, str] = field(default_factory=dict)


class MemoryBroker:
    """Test double. Production uses Kafka so a crash can replay the log."""

    def __init__(self) -> None:
        self.messages: list[QueueMessage] = []

    async def publish(self, topic: str, key: str, value: dict, headers: dict[str, str] | None = None) -> None:
        self.messages.append(QueueMessage(topic=topic, key=key, value=value, headers=dict(headers or {})))

    async def start(self) -> None:
        return None

    async def close(self) -> None:
        return None

    def of(self, topic: str) -> list[QueueMessage]:
        return [message for message in self.messages if message.topic == topic]
