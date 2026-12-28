import asyncio
from unittest.mock import AsyncMock

import pytest

from linksurf.common.models import Content, MimeType, ResourceType, URL
from linksurf.common.payload import Payload
from linksurf.common.types import Error
from linksurf.components.base import Decision, Component, RuleResponse, FilterResponse, PrioritizerResponse, \
    ConsumerComponent, LooperComponent
from linksurf.events.bus import EventBus
from linksurf.observability import Outcome, current_observation
from tests.fakes.broker import FakeBroker
from tests.fakes.executors import FakeRule, FakeDeduplicator, FakeFilter, FakePrioritizer


# TODO: Add tests for the _save_execution function

class TestBaseComponent:
    async def test_persists_only_link_count_for_messages_from_older_workers(self):
        component = Component(FakeBroker())
        component.NAME = "Storage"
        component.FINAL = True
        component.database = AsyncMock()
        component.database.update_crawl.return_value = False
        content = Content("key", MimeType.HTML, extracted={"links": [{"target": "https://example.com/next"}]})
        payload = Payload(URL("https://example.com"), crawl_id="crawl", content=content)

        await component.run(payload, AsyncMock(return_value=None))

        fields = component.database.update_crawl.await_args.args[2]
        assert fields["content"]["extracted"] == {"link_count": 1}

    @pytest.mark.parametrize("outcome", [Outcome.REJECTED, Outcome.DUPLICATE, Outcome.ERROR])
    async def test_unadmitted_frontier_attempts_only_count_component_outcomes(self, metrics, listener, outcome):
        component = Component(FakeBroker())
        component.NAME = "Frontier"
        component.database = AsyncMock()
        payload = Payload(URL("https://example.com"), crawl_id="unadmitted-crawl")

        async def process(payload):
            current_observation().set_outcome(outcome)

            if outcome == Outcome.ERROR:
                return Error("Admission failed")

        await component.run(payload, process)

        assert metrics.registry.get_sample_value(
            "linksurf_component_executions_total", {"component": "Frontier", "outcome": outcome.value},
        ) == 1
        assert metrics.registry.get_sample_value("linksurf_crawl_completions_total", {"outcome": "skipped", "resource": "page"}) == 0
        assert metrics.registry.get_sample_value("linksurf_crawl_completions_total", {"outcome": "errored", "resource": "page"}) == 0
        component.database.update_crawl.assert_not_awaited()

    @pytest.mark.parametrize("source", [ResourceType.PAGE, ResourceType.SITEMAP])
    async def test_duration_uses_input_resource_and_completion_uses_final_resource(self, metrics, source):
        component = Component(FakeBroker())
        component.NAME = "Parser"
        component.database = AsyncMock()
        component.database.update_crawl.return_value = True
        payload = Payload(URL("https://example.com/map"), crawl_id="crawl", resource=source)

        async def process(payload):
            payload.resource = ResourceType.SITEMAP

        await component.run(payload, process)

        assert metrics.registry.get_sample_value("linksurf_component_executions_duration_seconds_count", {
            "component": "Parser", "resource": source.value,
        }) == 1
        assert metrics.registry.get_sample_value("linksurf_crawl_completions_total", {
            "outcome": "skipped", "resource": "sitemap",
        }) == 1
        assert metrics.registry.get_sample_value("linksurf_crawl_uploaded_objects_total", {"outcome": "skipped"}) == 0

    @pytest.mark.parametrize("outcome", ["succeeded", "skipped", "errored"])
    async def test_attributes_uploaded_bytes_once_when_crawl_finishes(self, metrics, outcome):
        component = Component(FakeBroker())
        component.NAME = "Storage" if outcome == "succeeded" else "Parser"
        component.FINAL = outcome == "succeeded"
        component.database = AsyncMock()
        component.database.update_crawl.side_effect = [False, True, False]
        payload = Payload(
            URL("https://example.com"), crawl_id="crawl", metadata={"uploaded_blob_bytes": 73},
        )
        delivered = Payload.from_dict(payload.to_dict())

        async def finish(payload):
            if outcome == "errored":
                return Error("Cannot parse body")

        await component.run(delivered, finish)
        assert metrics.registry.get_sample_value("linksurf_crawl_uploaded_objects_total", {"outcome": outcome}) == 0

        await component.run(delivered, finish)
        await component.run(delivered, finish)

        assert metrics.registry.get_sample_value("linksurf_crawl_uploaded_objects_total", {"outcome": outcome}) == 1
        assert metrics.registry.get_sample_value("linksurf_crawl_uploaded_bytes_total", {"outcome": outcome}) == 73

    async def test_configured_component_and_executor_outcomes_start_at_zero(self, metrics, settings, services):
        component = Component(FakeBroker())
        component.rules = [FakeRule()]
        component.filters = [FakeFilter()]

        await component.on_start(settings, services)
        await component.on_start(settings, services)

        for outcome in Outcome:
            assert metrics.registry.get_sample_value(
                "linksurf_component_executions_total", {"component": component.NAME, "outcome": outcome.value},
            ) == 0

        for kind, executor, outcomes in (
            ("rule", "FakeRule", ("success", "rejected", "error", "cancelled")),
            ("filter", "FakeFilter", ("success", "rejected", "error", "cancelled")),
        ):
            for outcome in outcomes:
                assert metrics.registry.get_sample_value("linksurf_executor_results_total", {
                    "component": component.NAME, "kind": kind, "executor": executor, "outcome": outcome,
                }) == 0

    async def test_crawl_duration_survives_delivery_and_is_only_counted_on_completion(self, metrics, listener):
        import json
        from datetime import datetime, timedelta, timezone

        component = Component(FakeBroker())
        component.NAME = "Storage"
        component.FINAL = True
        component.database = AsyncMock()
        component.database.update_crawl.return_value = True
        admitted_at = datetime.now(timezone.utc) - timedelta(minutes=5)
        original = Payload(URL("https://example.com"), crawl_id="crawl", crawl_started_at=admitted_at)
        payload = Payload.from_dict(json.loads(json.dumps(original.to_dict())))

        async def store(payload):
            return None

        await component.run(payload, store)

        assert payload.crawl_started_at == admitted_at
        labels = {"outcome": "succeeded"}
        assert metrics.registry.get_sample_value("linksurf_crawl_duration_seconds_count", labels) == 1
        assert 300 <= metrics.registry.get_sample_value("linksurf_crawl_duration_seconds_sum", labels) < 302
        assert metrics.registry.get_sample_value("linksurf_pipeline_urls_total", {"stage": "stored"}) == 1

        component.database.update_crawl.return_value = False
        await component.run(payload, store)

        assert metrics.registry.get_sample_value("linksurf_crawl_duration_seconds_count", labels) == 1
        assert metrics.registry.get_sample_value("linksurf_pipeline_urls_total", {"stage": "stored"}) == 1

    @pytest.mark.parametrize("kind,attribute,method,executor_type,response_type", [
        ("rule", "rules", "rule", FakeRule, RuleResponse),
        ("filter", "filters", "filter", FakeFilter, FilterResponse),
    ])
    @pytest.mark.parametrize("result", ["success", "rejected", "returned_error", "raised_error", "cancelled"])
    async def test_records_executor_result_once(
            self, metrics, listener, kind, attribute, method, executor_type, response_type, result,
    ):
        class FakeComponent(Component):
            pass

        component = FakeComponent(FakeBroker())
        executor = executor_type()
        setattr(component, attribute, [executor])
        payload = Payload(URL("https://example.com"))
        error = Error("Failed") if result == "returned_error" else None
        decision = Decision.REJECT if result == "rejected" else Decision.ALLOW
        response = response_type(decision=decision if error is None else None, error=error)
        finish = AsyncMock()
        EventBus().on(f"{kind}.finish", finish)

        if result in {"raised_error", "cancelled"}:
            failure = asyncio.CancelledError() if result == "cancelled" else ValueError("Failed")
            executor.mock(failure)

            with pytest.raises(type(failure)) as caught:
                await getattr(component, method)(payload)

            assert caught.value is failure
        else:
            executor.mock(response)
            actual = await getattr(component, method)(payload)

            assert actual == (decision is Decision.ALLOW if error is None else None, error)

        if result in {"success", "rejected"}:
            finish.assert_awaited_once()
            assert finish.await_args.args[0].allowed is (result == "success")
        else:
            finish.assert_not_awaited()

        outcome = "success"

        if result in {"returned_error", "raised_error"}:
            outcome = "error"
        elif result == "cancelled":
            outcome = "cancelled"
        elif result == "rejected":
            outcome = "rejected"

        labels = {
            "component": "FakeComponent",
            "kind": kind,
            "executor": executor_type.__name__,
            "outcome": outcome,
        }
        assert metrics.registry.get_sample_value("linksurf_executor_results_total", labels) == 1
        assert executor.executions == [payload]

    def test_initializes_with_default_elements(self):
        class FakeComponent(Component):
            pass

        broker = FakeBroker()
        component = FakeComponent(broker)

        assert component.broker is broker
        assert len(component.rules) == 0
        assert component.deduplicator is None
        assert len(component.filters) == 0
        assert component.deduplicator is None
        assert component.NAME == "FakeComponent"

    def test_initializes_with_defined_name(self):
        class FakeComponent(Component):
            NAME = "MyFakeComponent"

        broker = FakeBroker()
        component = FakeComponent(broker)

        assert component.NAME == "MyFakeComponent"

    async def test_assign_database_and_start_executors(self, settings, services):
        rule = FakeRule()
        deduplicator = FakeDeduplicator()
        filter = FakeFilter()
        prioritizer = FakePrioritizer()

        executors = [rule, deduplicator, filter, prioritizer]

        class FakeComponent(Component):
            def __init__(self, broker):
                super().__init__(broker)

                self.rules = [rule]
                self.deduplicator = deduplicator
                self.filters = [filter]
                self.prioritizer = prioritizer

        broker = FakeBroker()
        component = FakeComponent(broker)

        await component.on_start(settings, services)

        assert component.database is services.database
        for executor in executors:
            assert executor.calls["on_start"] == 1

    async def test_stop_executors(self, settings, services):
        rule = FakeRule()
        deduplicator = FakeDeduplicator()
        filter = FakeFilter()
        prioritizer = FakePrioritizer()

        executors = [rule, deduplicator, filter, prioritizer]

        class FakeComponent(Component):
            def __init__(self, broker):
                super().__init__(broker)

                self.rules = [rule]
                self.deduplicator = deduplicator
                self.filters = [filter]
                self.prioritizer = prioritizer

        broker = FakeBroker()
        component = FakeComponent(broker)

        await component.on_stop()

        for executor in executors:
            assert executor.calls["on_stop"] == 1

    async def test_executes_rule_and_emit_events(self, settings, services, listener):
        rule = FakeRule()

        class FakeComponent(Component):
            def __init__(self, broker):
                super().__init__(broker)

                self.rules = [rule]

        broker = FakeBroker()
        component = FakeComponent(broker)

        payload = Payload(url=URL("https://example.com"))

        await component.on_start(settings, services)

        rule.mock(RuleResponse(decision=Decision.ALLOW))
        proceed, error = await component.rule(payload)

        assert proceed is True
        assert error is None
        assert rule.executions == [payload]
        assert listener.calls == {
            "rule.start": 1,
            "rule.finish": 1,
        }

        rule.mock(RuleResponse(error=Error("Something went wrong.")))
        proceed, error = await component.rule(payload)

        assert proceed is None
        assert error is not None
        assert error.message == "Something went wrong."
        assert rule.executions == [payload, payload]
        assert listener.calls == {
            "rule.start": 2,
            "rule.finish": 1,
            "rule.error": 1,
        }

    @pytest.mark.skip(reason="FakeDeduplicator not fully implemented")
    async def test_executes_deduplicator_and_emit_events(self, settings, services, listener):
        deduplicator = FakeDeduplicator()

        class FakeComponent(Component):
            pass

        broker = FakeBroker()
        component = FakeComponent(broker)

        payload = Payload(url=URL("https://example.com"))

        await component.on_start(settings, services)

        with pytest.raises(Exception, match="Deduplicator not defined."):
            await component.deduplicate(payload)

        assert listener.calls == {}

        component.deduplicator = deduplicator

        # deduplicator.mock("check", DeduplicatorCheckResponse(False, None))
        # deduplicator.mock("register", None)
        seen, error = await component.deduplicate(payload)

        assert seen is False
        assert error is None
        assert deduplicator.executions == [payload]
        assert listener.calls == {
            "deduplicator.start": 1,
            "deduplicator.finish": 1,
        }

        # deduplicator.mock("check", DeduplicatorCheckResponse(False, None))
        # deduplicator.mock("register", Error("Something went wrong."))
        seen, error = await component.deduplicate(payload)

        assert seen is None
        assert error is not None
        assert error.message == "Something went wrong."
        assert deduplicator.executions == [payload, payload]
        assert listener.calls == {
            "deduplicator.start": 2,
            "deduplicator.finish": 1,
            "deduplicator.error": 1,
        }

    async def test_executes_filter_and_emit_events(self, settings, services, listener):
        filter = FakeFilter()

        class FakeComponent(Component):
            def __init__(self, broker):
                super().__init__(broker)

                self.filters = [filter]

        broker = FakeBroker()
        component = FakeComponent(broker)

        payload = Payload(url=URL("https://example.com"))

        await component.on_start(settings, services)

        filter.mock(FilterResponse(decision=Decision.ALLOW, metadata={"country": "BR"}))
        proceed, error = await component.filter(payload)

        assert proceed is True
        assert error is None
        assert payload.metadata == {"country": "BR"}
        assert filter.executions == [payload]
        assert listener.calls == {
            "filter.start": 1,
            "filter.finish": 1,
        }

        filter.mock(FilterResponse(decision=Decision.REJECT))
        proceed, error = await component.filter(payload)

        assert proceed is False
        assert error is None
        assert filter.executions == [payload, payload]
        assert listener.calls == {
            "filter.start": 2,
            "filter.finish": 2,
        }

        filter.mock(FilterResponse(error=Error("Something went wrong.")))
        proceed, error = await component.filter(payload)

        assert proceed is None
        assert error is not None
        assert error.message == "Something went wrong."
        assert filter.executions == [payload, payload, payload]
        assert listener.calls == {
            "filter.start": 3,
            "filter.finish": 2,
            "filter.error": 1,
        }

    async def test_executes_prioritizer_and_emit_events(self, settings, services, listener):
        prioritizer = FakePrioritizer()

        class FakeComponent(Component):
            pass

        broker = FakeBroker()
        component = FakeComponent(broker)

        payload = Payload(url=URL("https://example.com"))

        await component.on_start(settings, services)

        with pytest.raises(Exception, match="Prioritizer not defined."):
            await component.prioritize(payload)

        assert listener.calls == {}

        component.prioritizer = prioritizer

        prioritizer.mock(PrioritizerResponse(priority=5))
        priority, error = await component.prioritize(payload)

        assert priority == 5
        assert error is None
        assert prioritizer.executions == [payload]
        assert listener.calls == {
            "prioritizer.start": 1,
            "prioritizer.finish": 1,
        }

        prioritizer.mock(PrioritizerResponse(error=Error("Something went wrong.")))
        priority, error = await component.prioritize(payload)

        assert priority is None
        assert error is not None
        assert error.message == "Something went wrong."
        assert prioritizer.executions == [payload, payload]
        assert listener.calls == {
            "prioritizer.start": 2,
            "prioritizer.finish": 1,
            "prioritizer.error": 1,
        }

    async def test_publishes_payload_to_broker(self, settings, services, listener):
        class FakeComponent(Component):
            pass

        broker = FakeBroker()
        component = FakeComponent(broker)

        await component.on_start(settings, services)

        payload1 = Payload(url=URL("https://example.com/1"), priority=1)

        await component.publish("topic", payload1)

        assert listener.calls == {
            "component.publish": 1
        }
        assert broker.messages.get("topic") == [(payload1, 1)]

        payload2 = Payload(url=URL("https://example.com/2"), priority=2)
        payload3 = Payload(url=URL("https://example.com/3"), priority=3)

        await component.publish("topic", payload2, payload3)

        assert listener.calls == {
            "component.publish": 2,
        }
        assert broker.messages.get("topic") == [(payload1, 1), (payload2, 2), (payload3, 3)]

    async def test_returned_errors_and_cancelled_attempts_are_persisted(self, metrics):
        component = Component(FakeBroker())
        component.NAME = "Parser"
        component.database = AsyncMock()
        payload = Payload(URL("https://example.com"), crawl_id="scheduled-crawl")

        async def failure(payload):
            return Error("returned failure")

        await component.run(payload, failure)

        execution = component.database.update_crawl.call_args.args[1]
        assert execution.outcome == "error"
        assert execution.error == "returned failure"
        assert component.database.update_crawl.call_args.args[2]["status"] == "errored"

        payload.retrying = True

        async def cancellation(payload):
            raise asyncio.CancelledError()

        with pytest.raises(asyncio.CancelledError):
            await component.run(payload, cancellation)

        assert payload.crawl_id == "scheduled-crawl"
        assert component.database.update_crawl.call_args.args[1].outcome == "cancelled"
        assert metrics.registry.get_sample_value("linksurf_component_in_flight", {"component": "Parser"}) == 0


class TestConsumerComponent:
    async def test_subscription_fails_when_concurrency_is_lower_than_one(self, settings, services, listener):
        class FakeComponent(ConsumerComponent):
            TOPIC = "topic"

            async def on_start(self, settings, services):
                await super().on_start(settings, services)

                await self.subscribe(self.TOPIC, self.consume, concurrency=0)

            async def consume(self, payload: Payload):
                pass

        broker = FakeBroker()
        component = FakeComponent(broker)

        with pytest.raises(ValueError, match="Concurrency must be >= 1."):
            await component.on_start(settings, services)

    async def test_subscribes_using_broker(self, settings, services, listener):
        class FakeComponent(ConsumerComponent):
            TOPIC = "topic"

            async def on_start(self, settings, services):
                await super().on_start(settings, services)

                await self.subscribe(self.TOPIC, self.consume)

            async def consume(self, payload: Payload):
                pass

        broker = FakeBroker()
        component = FakeComponent(broker)

        await component.on_start(settings, services)

        assert broker.handlers.get("topic") is not None
        assert listener.calls == {
            "component.subscribe": 1
        }

    async def test_executes_handler_when_subscribed_topic_receives_message(self, settings, services, listener):
        class FakeComponent(ConsumerComponent):
            TOPIC = "topic"

            async def on_start(self, settings, services):
                await super().on_start(settings, services)

                await self.subscribe(self.TOPIC, self.consume)

            async def consume(self, payload: Payload):
                pass

        broker = FakeBroker()
        component = FakeComponent(broker)

        await component.on_start(settings, services)

        payload = Payload(url=URL("https://example.com/"), priority=1)

        await component.publish("topic", payload)

        assert broker.messages.get("topic") == [(payload, 1)]
        assert listener.calls == {
            "component.subscribe": 1,
            "component.publish": 1,
            "component.start": 1,
            "component.finish": 1,
        }

    async def test_emits_returned_error_when_handling_message(self, settings, services, listener):
        class FakeComponent(ConsumerComponent):
            TOPIC = "topic"

            async def on_start(self, settings, services):
                await super().on_start(settings, services)

                await self.subscribe(self.TOPIC, self.consume)

            async def consume(self, payload: Payload):
                return Error("Something went wrong.")

        broker = FakeBroker()
        component = FakeComponent(broker)

        await component.on_start(settings, services)

        payload = Payload(url=URL("https://example.com/"), priority=1)

        await component.publish("topic", payload)

        assert listener.calls == {
            "component.subscribe": 1,
            "component.publish": 1,
            "component.start": 1,
            "component.error": 1,
        }

    async def test_catches_exceptions_when_handling_message(self, settings, services, listener):
        class FakeComponent(ConsumerComponent):
            TOPIC = "topic"

            async def on_start(self, settings, services):
                await super().on_start(settings, services)

                await self.subscribe(self.TOPIC, self.consume)

            async def consume(self, payload: Payload):
                raise Exception("Something went wrong.")

        broker = FakeBroker()
        component = FakeComponent(broker)

        await component.on_start(settings, services)

        payload = Payload(url=URL("https://example.com/"), priority=1)

        await component.publish("topic", payload)

        assert listener.calls == {
            "component.subscribe": 1,
            "component.publish": 1,
            "component.start": 1,
            "component.error": 1,
        }


class TestLooperComponent:
    async def test_processes_pulled_payload(self, listener):
        payload = Payload(URL("https://example.com"))
        received = []

        class FakeComponent(LooperComponent):
            async def pull(self):
                # allow only a single payload to process.
                self._looping = False

                return payload, "*"

            async def process(self, _payload, extra):
                received.append((_payload, extra))

                return None

        component = FakeComponent(FakeBroker())

        try:
            await component.loop(
                component.pull,
                component.process,
            )

            tasks = tuple(component._loop_tasks)

            await asyncio.wait_for(
                asyncio.gather(*tasks),
                timeout=1,
            )

            assert received == [(payload, "*")]
            assert listener.calls == {
                "component.loop": 1,
                "component.start": 1,
                "component.finish": 1,
            }
        finally:
            await component.on_stop()

    async def test_emits_returned_error_when_handling_pulled_payload(self, listener):
        payload = Payload(URL("https://example.com"))

        class FakeComponent(LooperComponent):
            async def pull(self):
                self._looping = False

                return payload, "*"

            async def process(self, _payload, extra):
                return Error("Something went wrong.")

        component = FakeComponent(FakeBroker())

        try:
            await component.loop(
                component.pull,
                component.process,
            )

            await asyncio.wait_for(
                asyncio.gather(*component._loop_tasks),
                timeout=1,
            )

            assert listener.calls == {
                "component.loop": 1,
                "component.start": 1,
                "component.error": 1,
            }
        finally:
            await component.on_stop()

    async def test_catches_exceptions_when_handling_pulled_payload(self, listener):
        payload = Payload(URL("https://example.com"))

        class FakeComponent(LooperComponent):
            async def pull(self):
                self._looping = False

                return payload, "*"

            async def process(self, _payload, extra):
                raise Exception("Something went wrong.")

        component = FakeComponent(FakeBroker())

        try:
            await component.loop(
                component.pull,
                component.process,
            )

            await asyncio.wait_for(
                asyncio.gather(*component._loop_tasks),
                timeout=1,
            )

            assert listener.calls == {
                "component.loop": 1,
                "component.start": 1,
                "component.error": 1,
            }
        finally:
            await component.on_stop()

    async def test_waits_for_in_flight_processing(self):
        payload = Payload(URL("https://example.com"))
        processing_started = asyncio.Event()
        release_processing = asyncio.Event()

        class FakeComponent(LooperComponent):
            async def pull(self):
                return payload, "*"

            async def process(self, _payload, extra):
                processing_started.set()

                await release_processing.wait()

                return None

        component = FakeComponent(FakeBroker())
        stopping = None

        try:
            await component.loop(
                component.pull,
                component.process,
            )

            await asyncio.wait_for(
                processing_started.wait(),
                timeout=1,
            )

            stopping = asyncio.create_task(component.on_stop())

            # Allow on_stop() to reach the in-flight gather.
            await asyncio.sleep(0)

            assert not stopping.done()

            release_processing.set()

            await asyncio.wait_for(stopping, timeout=1)

            assert component._looping is False
            assert component._loop_tasks == []
            assert component._loop_in_flight == set()
        finally:
            release_processing.set()

            if stopping is not None and not stopping.done():
                await stopping

            if stopping is None:
                await component.on_stop()
