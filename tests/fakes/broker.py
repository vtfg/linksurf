from collections import defaultdict
from typing import Any, Callable

from linksurf.broker.base import Broker
from linksurf.common.payload import Payload


class FakeBroker(Broker):
    def __init__(self):
        self.handlers: dict[str, tuple[Callable[[Any], Any], int]] = {}
        self.messages: dict[str, list[tuple[Any, int]]] = defaultdict(list)

    async def subscribe(self, topic: str, handler: Callable[[Any], Any], concurrency: int = 1):
        self.handlers[topic] = (handler, concurrency)

    async def publish(self, topic: str, *messages: tuple[Payload, int]) -> None:
        for payload, priority in messages:
            self.messages[topic].append((payload, priority))

            if self.handlers.get(topic):
                await self.handlers[topic][0](payload)
