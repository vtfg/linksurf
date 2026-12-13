import asyncio
import json
from typing import Any, Callable, Awaitable

import aio_pika

from linksurf.broker.base import Broker
from linksurf.common.constants import MAX_QUEUE_PRIORITY, MIN_QUEUE_PRIORITY
from linksurf.common.payload import Payload
from linksurf.logger import Logger

EXCHANGE = "linksurf.exchange"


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

    async def connect(self):
        connection = await aio_pika.connect_robust(
            host=self.host,
            port=self.port,
            login=self.username,
            password=self.password,
        )

        channel = await connection.channel()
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

    async def seed(self, topic: str, data: Any):
        await self.publish(topic, data, MAX_QUEUE_PRIORITY)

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
                        data = Payload.from_dict(json.loads(message.body))
                    except Exception as e:
                        Logger().error("broker.malformed_message", exception=str(e))

                        await message.reject(requeue=False)

                        return

                    await handler(data)
            finally:
                self._in_flight.discard(task)

        consumer_tag = await queue.consume(callback)
        self._consumers.append((queue, consumer_tag))

    async def publish(self, topic: str, data: Any, priority: int = MIN_QUEUE_PRIORITY):
        if self.exchange is None:
            raise RuntimeError("Broker is not connected.")

        await self.exchange.publish(
            aio_pika.Message(
                body=json.dumps(data.to_dict()).encode(),
                content_type="application/json",
                content_encoding="utf-8",
                delivery_mode=aio_pika.DeliveryMode.PERSISTENT,
                priority=priority,
            ),
            routing_key=topic,
        )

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
