from typing import Any, Callable

from linksurf.common.constants import MAX_QUEUE_PRIORITY
from linksurf.common.payload import Payload


class Broker:
    async def connect(self):
        raise NotImplementedError()

    async def disconnect(self):
        raise NotImplementedError()

    async def seed(self, topic: str, *payloads: Payload) -> None:
        await self.publish(topic, *((payload, MAX_QUEUE_PRIORITY) for payload in payloads))

    async def subscribe(self, topic: str, handler: Callable[[Any], Any], concurrency: int = 1):
        raise NotImplementedError()

    async def publish(self, topic: str, *messages: tuple[Payload, int]) -> None:
        """
        Publish payloads paired with their queue priorities.
        """

        raise NotImplementedError()

    async def loop(self):
        raise NotImplementedError()

    def stop(self):
        raise NotImplementedError()
