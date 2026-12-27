import asyncio
import json
from unittest.mock import AsyncMock, MagicMock, patch

import aio_pika
import pytest

from linksurf.broker.rabbitmq import PUBLISH_BATCH_SIZE, PUBLISH_CONFIRM_WINDOW, RabbitMQBroker
from linksurf.common.constants import MAX_QUEUE_PRIORITY
from linksurf.common.models import ResourceType, URL
from linksurf.common.payload import Payload
from linksurf.components.base import ConsumerComponent
from linksurf.observability import Outcome, current_observation


class TestRabbitMQBroker:
    @pytest.fixture
    async def consumer(self):
        broker = RabbitMQBroker()
        broker.connection = AsyncMock()
        queue = broker.connection.channel.return_value.declare_queue.return_value
        handler = AsyncMock()
        await broker.subscribe("url.process", handler)
        return queue.consume.await_args.args[0], handler

    async def test_logs_malformed_delivery_context(self, consumer):
        callback, handler = consumer
        message = MagicMock(body=b'{}', reject=AsyncMock(), routing_key="url.process", message_id="test")

        with patch("linksurf.broker.rabbitmq.Logger") as logger:
            await callback(message)

        logger.return_value.error.assert_called_once_with(
            "broker.malformed_message", queue="url.process", routing_key="url.process",
            message_id="test", exception="Payload requires a top-level 'url' field.",
        )
        handler.assert_not_awaited()
        message.reject.assert_awaited_once_with(requeue=False)

    @pytest.mark.parametrize("confirm_failed", [False, True])
    async def test_bulk_publish_settles_the_window_before_returning(self, confirm_failed):
        broker = RabbitMQBroker()
        window_sent = asyncio.Event()
        first_settled = asyncio.Event()
        settle_others = asyncio.Event()
        sent = 0
        settled = 0

        async def publish(message, routing_key):
            nonlocal sent, settled
            sent += 1
            index = sent

            if sent == PUBLISH_CONFIRM_WINDOW:
                window_sent.set()

            try:
                if index == 1:
                    await window_sent.wait()
                    first_settled.set()

                    if confirm_failed:
                        raise OSError("confirmation failed")
                else:
                    await settle_others.wait()
            finally:
                settled += 1

        broker.exchange = MagicMock(publish=AsyncMock(side_effect=publish))
        payloads = tuple(
            Payload(URL(f"https://example.com/{index}"))
            for index in range(PUBLISH_BATCH_SIZE * PUBLISH_CONFIRM_WINDOW + 1)
        )
        task = asyncio.create_task(broker.publish("url.process", *((payload, 0) for payload in payloads)))

        try:
            await asyncio.wait_for(first_settled.wait(), timeout=1)
            assert sent == PUBLISH_CONFIRM_WINDOW
            assert settled == 1
            assert not task.done()
            settle_others.set()

            if confirm_failed:
                with pytest.raises(OSError, match="confirmation failed"):
                    await task

                assert settled == PUBLISH_CONFIRM_WINDOW
            else:
                await task
                assert settled == PUBLISH_CONFIRM_WINDOW + 1
        finally:
            if not task.done():
                task.cancel()
                await asyncio.gather(task, return_exceptions=True)

    async def test_batched_delivery_records_execution_metrics_per_payload(self, metrics, listener):
        queue = MagicMock(bind=AsyncMock(), consume=AsyncMock(return_value="consumer"))
        channel = MagicMock(set_qos=AsyncMock(), declare_queue=AsyncMock(return_value=queue))
        broker = RabbitMQBroker()
        broker.connection = MagicMock(channel=AsyncMock(return_value=channel))
        broker.exchange = MagicMock(publish=AsyncMock())
        component = ConsumerComponent(broker)
        component.NAME = "Frontier"
        labels = {"component": component.NAME}
        duration_labels = {**labels, "resource": ResourceType.PAGE.value}
        duration_count = "linksurf_component_executions_duration_seconds_count"
        payloads = tuple(Payload(URL(f"https://example.com/{path}")) for path in ("new", "duplicate", "another"))
        processed = []
        in_flight = []
        previous_samples = []

        async def process(payload):
            in_flight.append(metrics.registry.get_sample_value("linksurf_component_in_flight", labels))
            previous_samples.append(metrics.registry.get_sample_value(duration_count, duration_labels) or 0)
            if payload.url.path == "/duplicate":
                current_observation().set_outcome(Outcome.DUPLICATE)
            processed.append(payload.url.address)

        await component.subscribe("url.process", process, concurrency=1)
        await broker.publish("url.process", *((payload, 0) for payload in payloads))

        broker.exchange.publish.assert_awaited_once()
        message = MagicMock(body=broker.exchange.publish.await_args.args[0].body)
        consume = queue.consume.await_args.args[0]
        await consume(message)

        assert processed == [payload.url.address for payload in payloads]
        assert in_flight == [1, 1, 1]
        assert previous_samples == [0, 1, 2]
        assert metrics.registry.get_sample_value(duration_count, duration_labels) == 3
        assert metrics.registry.get_sample_value("linksurf_component_in_flight", labels) == 0
        assert metrics.registry.get_sample_value(
            "linksurf_component_executions_total", {**labels, "outcome": "success"},
        ) == 2
        assert metrics.registry.get_sample_value(
            "linksurf_component_executions_total", {**labels, "outcome": "duplicate"},
        ) == 1

    async def test_seed_splits_large_batches_at_maximum_priority(self):
        broker = RabbitMQBroker()
        broker.exchange = MagicMock(publish=AsyncMock())
        payloads = tuple(Payload(URL(f"https://example.com/{index}")) for index in range(PUBLISH_BATCH_SIZE + 1))

        await broker.seed("url.process", *payloads)

        messages = [call.args[0] for call in broker.exchange.publish.await_args_list]
        assert [message.priority for message in messages] == [MAX_QUEUE_PRIORITY, MAX_QUEUE_PRIORITY]
        assert [len(broker._decode_payloads(message.body)) for message in messages] == [PUBLISH_BATCH_SIZE, 1]

    async def test_publish_tuple_preserves_payload_order_and_priority(self):
        broker = RabbitMQBroker()
        broker.exchange = MagicMock()
        broker.exchange.publish = AsyncMock()
        payloads = tuple(
            Payload(URL(f"https://example.com/{index}"), priority=2)
            for index in range(PUBLISH_BATCH_SIZE + 1)
        ) + (Payload(URL("https://example.com/last"), priority=3),)

        await broker.publish("url.process", *((payload, payload.priority) for payload in payloads))
        await broker.publish("url.process", (payloads[0], 4))

        calls = broker.exchange.publish.await_args_list
        published = [call.args[0] for call in calls]
        assert [call.kwargs["routing_key"] for call in calls] == ["url.process"] * 4
        assert [message.priority for message in published] == [2, 2, 3, 4]
        assert all(message.delivery_mode is aio_pika.DeliveryMode.PERSISTENT for message in published)
        assert json.loads(published[-1].body) == payloads[0].to_dict()
        decoded = [
            payload
            for message in published[:-1]
            for payload in broker._decode_payloads(message.body)
        ]
        assert [payload.to_dict() for payload in decoded] == [payload.to_dict() for payload in payloads]

    @pytest.mark.parametrize("batch", [[], None, [None] * (PUBLISH_BATCH_SIZE + 1)])
    def test_rejects_malformed_or_unbounded_batch(self, batch):
        with pytest.raises(ValueError, match="Invalid payload batch"):
            RabbitMQBroker._decode_payloads(json.dumps({"payloads": batch}).encode())
