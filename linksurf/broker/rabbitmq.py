import asyncio
import json
from collections.abc import Sequence
from contextlib import nullcontext
from itertools import batched, groupby
from typing import Callable, Awaitable

import aio_pika

from linksurf.broker.base import Broker
from linksurf.common.constants import MAX_QUEUE_PRIORITY
from linksurf.common.payload import Payload
from linksurf.logger import Logger
from linksurf.observability import metrics

EXCHANGE = "linksurf.exchange"
PUBLISH_BATCH_SIZE = 32
PUBLISH_CONFIRM_WINDOW = 8
MAX_BULK_CONFIRMS_IN_FLIGHT = 32


class RabbitMQBroker(Broker):
    def __init__(self, host: str = "localhost", port: int = 5672, username: str = "guest", password: str = "guest"):
        super().__init__()

        self.host = host
        self.port = port
        self.username = username
        self.password = password
        self.connection: aio_pika.abc.AbstractRobustConnection | None = None
        self.channel: aio_pika.abc.AbstractChannel | None = None
        self.exchange: aio_pika.abc.AbstractExchange | None = None

        self._consumers: list[tuple[aio_pika.abc.AbstractQueue, str]] = []
        self._in_flight: set[asyncio.Task] = set()
        self._bulk_confirm_slots = asyncio.Semaphore(MAX_BULK_CONFIRMS_IN_FLIGHT)

    async def connect(self):
        connection = await aio_pika.connect_robust(
            host=self.host,
            port=self.port,
            login=self.username,
            password=self.password,
        )

        channel = await connection.channel(publisher_confirms=True)
        exchange = await channel.declare_exchange(name=EXCHANGE, type="direct", durable=True)
        await channel.set_qos(prefetch_count=1)

        self.connection = connection
        self.channel = channel
        self.exchange = exchange

        self._stop_event = asyncio.Event()

    async def disconnect(self):
        if self.connection and not self.connection.is_closed:
            await self.connection.close()

        self.connection = None
        self.channel = None
        self.exchange = None

    async def subscribe(self, topic: str, handler: Callable[[Payload], Awaitable[None]], concurrency: int = 1):
        if concurrency < 1:
            raise ValueError("Concurrency must be >= 1.")

        # dedicated channel per subscription so prefetch can be tuned independently per topic
        channel = await self.connection.channel()
        await channel.set_qos(prefetch_count=concurrency)

        queue = await channel.declare_queue(
            name=topic, durable=True, arguments={"x-max-priority": MAX_QUEUE_PRIORITY}
        )
        await queue.bind(exchange=EXCHANGE, routing_key=topic)

        async def callback(message: aio_pika.abc.AbstractIncomingMessage):
            task = asyncio.current_task()
            self._in_flight.add(task)

            try:
                async with message.process(ignore_processed=True):
                    try:
                        payloads = self._decode_payloads(message.body)
                    except Exception as e:
                        Logger().error(
                            "broker.malformed_message",
                            queue=topic,
                            routing_key=message.routing_key,
                            message_id=message.message_id,
                            exception=str(e),
                        )

                        await message.reject(requeue=False)

                        return

                    for payload in payloads:
                        await handler(payload)
            finally:
                self._in_flight.discard(task)

        consumer_tag = await queue.consume(callback)
        self._consumers.append((queue, consumer_tag))

    async def publish(self, topic: str, *messages: tuple[Payload, int]) -> None:
        exchange = self.exchange

        if exchange is None:
            raise RuntimeError("Broker is not connected.")

        bulk = len(messages) > PUBLISH_BATCH_SIZE
        confirm_duration = metrics.broker_publish_confirm_duration.labels(queue=topic)

        async def publish_batch(batch: Sequence[Payload], batch_priority: int) -> None:
            if len(batch) == 1:
                body = batch[0].to_dict()
            else:
                body = {"payloads": [payload.to_dict() for payload in batch]}

            message = aio_pika.Message(
                body=json.dumps(body).encode(),
                content_type="application/json",
                content_encoding="utf-8",
                delivery_mode=aio_pika.DeliveryMode.PERSISTENT,
                priority=batch_priority,
            )

            slot = self._bulk_confirm_slots if bulk else nullcontext()

            async with slot:
                with confirm_duration.time():
                    await exchange.publish(message, routing_key=topic)

        groups = groupby(messages, key=lambda message: message[1])

        for batch_priority, group in groups:
            payloads = (payload for payload, _ in group)
            batches = batched(payloads, PUBLISH_BATCH_SIZE)

            for window in batched(batches, PUBLISH_CONFIRM_WINDOW):
                if len(window) == 1:
                    await publish_batch(window[0], batch_priority)

                    continue

                # Settle each in-flight publish before propagating a failed confirmation.
                results = await asyncio.gather(
                    *(publish_batch(batch, batch_priority) for batch in window),
                    return_exceptions=True,
                )

                for result in results:
                    if isinstance(result, BaseException):
                        raise result

    @staticmethod
    def _decode_payloads(body: bytes) -> list[Payload]:
        data = json.loads(body)
        if isinstance(data, dict) and "payloads" in data:
            payloads = data["payloads"]
            if not isinstance(payloads, list) or not 1 <= len(payloads) <= PUBLISH_BATCH_SIZE:
                raise ValueError("Invalid payload batch.")
            return [Payload.from_dict(payload) for payload in payloads]

        return [Payload.from_dict(data)]

    async def loop(self):
        # every queue is already being consumed at this point (subscribe() was called
        # once per component before this); this just blocks the coroutine open
        await self._stop_event.wait()

        # stop accepting new messages before disconnect() runs, then let whatever's
        # already in flight finish naturally instead of being cancelled mid-request
        for queue, consumer_tag in self._consumers:
            await queue.cancel(consumer_tag)

        if self._in_flight:
            Logger().info("broker.draining", pending=len(self._in_flight))

            await asyncio.gather(*self._in_flight, return_exceptions=True)

    def stop(self):
        if self._stop_event is not None:
            self._stop_event.set()
