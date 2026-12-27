import pytest

from linksurf.common.models import Country, URL
from linksurf.common.payload import Payload
from linksurf.common.types import Error
from linksurf.components.base import Decision, FilterResponse, PrioritizerResponse, RuleResponse
from linksurf.components.frontier import Frontier
from linksurf.components.frontier.deduplicators import URLDeduplicator
from linksurf.components.frontier.filters import CountryFilter, DNSFilter, RobotsExclusionFilter
from linksurf.components.frontier.prioritizers import MultiFactorPrioritizer
from linksurf.components.frontier.rules import (
    BLOCKED_EXTENSIONS,
    BlockedDomainsRule,
    SchemeRule,
    URLExtensionRule,
    URLLimitsRule,
)
from linksurf.services.database import URLModel
from linksurf.utils.hashing import bucketize
from tests.fakes.broker import FakeBroker
from tests.fakes.executors import FakeFilter, FakePrioritizer, FakeRule


class TestFrontier:
    def test_initializes_pipeline(self):
        broker = FakeBroker()
        component = Frontier(broker)

        assert component.broker is broker
        assert component.NAME == "Frontier"
        assert component.TOPIC == "url.process"

        assert len(component.rules) == 4
        assert isinstance(component.rules[0], SchemeRule)
        assert component.rules[0].allowed == ["http", "https"]
        assert isinstance(component.rules[1], URLExtensionRule)
        assert component.rules[1].blocked == BLOCKED_EXTENSIONS
        assert isinstance(component.rules[2], URLLimitsRule)
        assert component.rules[2].max_length == 2048
        assert component.rules[2].max_path_depth == 10
        assert isinstance(component.rules[3], BlockedDomainsRule)
        expected_blocked_domains = {"google.com", "iana.org", "tiktok.com", "wa.me", "wikipedia.org"}
        assert expected_blocked_domains <= component.rules[3].blocked

        assert isinstance(component.deduplicator, URLDeduplicator)

        assert [type(filter) for filter in component.filters] == [
            DNSFilter, CountryFilter, RobotsExclusionFilter,
        ]
        assert component.filters[1].allowed == [Country.BRAZIL]

        assert isinstance(component.prioritizer, MultiFactorPrioritizer)

    async def test_assigns_database_and_subscribes_on_start(self, settings, services, listener):
        broker = FakeBroker()
        component = Frontier(broker)
        component.rules = []
        component.deduplicator = None
        component.filters = []
        component.prioritizer = None

        await component.on_start(settings, services)

        handler, concurrency = broker.handlers[component.TOPIC]

        assert component.database is services.database
        assert callable(handler)
        assert concurrency == 100
        assert listener.calls == {
            "component.subscribe": 1,
        }

    async def test_stops_when_rule_rejects_payload(self, settings, services, listener):
        payload = Payload(URL("https://example.com"))
        rule = FakeRule()
        filter = FakeFilter()
        prioritizer = FakePrioritizer()
        component = Frontier(FakeBroker())
        component.rules = [rule]
        component.filters = [filter]
        component.prioritizer = prioritizer

        rule.mock(RuleResponse(decision=Decision.REJECT))

        await component.on_start(settings, services)

        error = await component.run(payload, component.process)

        assert error is None
        assert payload.deduplicated is False
        assert rule.executions == [payload]
        assert filter.executions == []
        assert prioritizer.executions == []
        assert services.cache.calls == {
            "on_start": 1,
        }
        assert services.database.calls == {
            "on_start": 1,
        }
        assert listener.calls == {
            "component.start": 1,
            "component.finish": 1,
            "component.subscribe": 1,
            "rule.start": 1,
            "rule.finish": 1,
        }

    async def test_returns_rule_error(self, settings, services, listener):
        payload = Payload(URL("https://example.com"))
        exception = RuntimeError("Rule failed.")
        rule = FakeRule()
        filter = FakeFilter()
        prioritizer = FakePrioritizer()
        component = Frontier(FakeBroker())
        component.rules = [rule]
        component.filters = [filter]
        component.prioritizer = prioritizer

        rule.mock(RuleResponse(error=Error("Rule failed.", exception=exception)))

        await component.on_start(settings, services)

        error = await component.run(payload, component.process)

        assert error is not None
        assert error.message == "Rule failed."
        assert error.exception is exception
        assert payload.deduplicated is False
        assert rule.executions == [payload]
        assert filter.executions == []
        assert prioritizer.executions == []
        assert services.cache.calls == {
            "on_start": 1,
        }
        assert services.database.calls == {
            "on_start": 1,
        }
        assert listener.calls == {
            "component.start": 1,
            "component.error": 1,
            "component.subscribe": 1,
            "rule.start": 1,
            "rule.error": 1,
        }

    async def test_returns_deduplicator_check_error(self, settings, services, listener):
        payload = Payload(URL("https://example.com"))
        exception = RuntimeError("Cache unavailable.")
        rule = FakeRule()
        filter = FakeFilter()
        prioritizer = FakePrioritizer()
        component = Frontier(FakeBroker())
        component.rules = [rule]
        component.filters = [filter]
        component.prioritizer = prioritizer

        rule.mock(RuleResponse(decision=Decision.ALLOW))
        services.cache.mock("is_url_seen", exception)

        await component.on_start(settings, services)

        error = await component.run(payload, component.process)

        assert error is not None
        assert error.message == "Cache lookup failed."
        assert error.retriable is True
        assert error.exception is exception
        assert payload.deduplicated is False
        assert rule.executions == [payload]
        assert filter.executions == []
        assert prioritizer.executions == []
        assert services.cache.calls == {
            "on_start": 1,
            "is_url_seen": 1,
        }
        assert services.database.calls == {
            "on_start": 1,
        }
        assert listener.calls == {
            "component.start": 1,
            "component.error": 1,
            "component.subscribe": 1,
            "rule.start": 1,
            "rule.finish": 1,
            "deduplicator.start": 1,
            "deduplicator.error": 1,
        }

    async def test_stops_when_url_was_already_seen(self, settings, services, listener):
        payload = Payload(URL("https://example.com"))
        rule = FakeRule()
        filter = FakeFilter()
        prioritizer = FakePrioritizer()
        component = Frontier(FakeBroker())
        component.rules = [rule]
        component.filters = [filter]
        component.prioritizer = prioritizer

        rule.mock(RuleResponse(decision=Decision.ALLOW))
        services.cache.mock("is_url_seen", True)

        await component.on_start(settings, services)

        error = await component.run(payload, component.process)

        assert error is None
        assert payload.deduplicated is True
        assert rule.executions == [payload]
        assert filter.executions == []
        assert prioritizer.executions == []
        assert services.cache.calls == {
            "on_start": 1,
            "is_url_seen": 1,
        }
        assert services.database.calls == {
            "on_start": 1,
        }
        assert listener.calls == {
            "component.start": 1,
            "component.finish": 1,
            "component.subscribe": 1,
            "rule.start": 1,
            "rule.finish": 1,
            "deduplicator.start": 1,
            "deduplicator.finish": 1,
        }

    async def test_returns_deduplicator_registration_error(self, settings, services, listener):
        payload = Payload(URL("https://example.com"))
        exception = RuntimeError("Cache unavailable.")
        rule = FakeRule()
        filter = FakeFilter()
        prioritizer = FakePrioritizer()
        component = Frontier(FakeBroker())
        component.rules = [rule]
        component.filters = [filter]
        component.prioritizer = prioritizer

        rule.mock(RuleResponse(decision=Decision.ALLOW))
        services.cache.mock("is_url_seen", False)
        services.cache.mock("mark_url_seen", exception)

        await component.on_start(settings, services)

        error = await component.run(payload, component.process)

        assert error is not None
        assert error.message == "Cache write failed."
        assert error.retriable is True
        assert error.exception is exception
        assert payload.deduplicated is False
        assert rule.executions == [payload]
        assert filter.executions == []
        assert prioritizer.executions == []
        assert services.cache.calls == {
            "on_start": 1,
            "is_url_seen": 1,
            "mark_url_seen": 1,
        }
        assert services.database.calls == {
            "on_start": 1,
        }
        assert listener.calls == {
            "component.start": 1,
            "component.error": 1,
            "component.subscribe": 1,
            "rule.start": 1,
            "rule.finish": 1,
            "deduplicator.start": 1,
            "deduplicator.error": 1,
        }

    async def test_stops_when_filter_rejects_payload(self, settings, services, listener):
        payload = Payload(URL("https://example.com"))
        rule = FakeRule()
        filter = FakeFilter()
        prioritizer = FakePrioritizer()
        component = Frontier(FakeBroker())
        component.rules = [rule]
        component.filters = [filter]
        component.prioritizer = prioritizer

        rule.mock(RuleResponse(decision=Decision.ALLOW))
        services.cache.mock("is_url_seen", False)
        services.cache.mock("mark_url_seen", None)
        filter.mock(FilterResponse(decision=Decision.REJECT))

        await component.on_start(settings, services)

        error = await component.run(payload, component.process)

        assert error is None
        assert payload.deduplicated is True
        assert rule.executions == [payload]
        assert filter.executions == [payload]
        assert prioritizer.executions == []
        assert services.cache.calls == {
            "on_start": 1,
            "is_url_seen": 1,
            "mark_url_seen": 1,
        }
        assert services.database.calls == {
            "on_start": 1,
        }
        assert listener.calls == {
            "component.start": 1,
            "component.finish": 1,
            "component.subscribe": 1,
            "rule.start": 1,
            "rule.finish": 1,
            "deduplicator.start": 1,
            "deduplicator.finish": 1,
            "filter.start": 1,
            "filter.finish": 1,
        }

    async def test_returns_filter_error(self, settings, services, listener):
        payload = Payload(URL("https://example.com"))
        exception = RuntimeError("Filter failed.")
        rule = FakeRule()
        filter = FakeFilter()
        prioritizer = FakePrioritizer()
        component = Frontier(FakeBroker())
        component.rules = [rule]
        component.filters = [filter]
        component.prioritizer = prioritizer

        rule.mock(RuleResponse(decision=Decision.ALLOW))
        services.cache.mock("is_url_seen", False)
        services.cache.mock("mark_url_seen", None)
        filter.mock(FilterResponse(error=Error("Filter failed.", exception=exception)))

        await component.on_start(settings, services)

        error = await component.run(payload, component.process)

        assert error is not None
        assert error.message == "Filter failed."
        assert error.exception is exception
        assert payload.deduplicated is True
        assert rule.executions == [payload]
        assert filter.executions == [payload]
        assert prioritizer.executions == []
        assert services.cache.calls == {
            "on_start": 1,
            "is_url_seen": 1,
            "mark_url_seen": 1,
        }
        assert services.database.calls == {
            "on_start": 1,
        }
        assert listener.calls == {
            "component.start": 1,
            "component.error": 1,
            "component.subscribe": 1,
            "rule.start": 1,
            "rule.finish": 1,
            "deduplicator.start": 1,
            "deduplicator.finish": 1,
            "filter.start": 1,
            "filter.error": 1,
        }

    async def test_returns_prioritizer_error(self, settings, services, listener):
        payload = Payload(URL("https://example.com"))
        exception = RuntimeError("Prioritizer failed.")
        rule = FakeRule()
        filter = FakeFilter()
        prioritizer = FakePrioritizer()
        component = Frontier(FakeBroker())
        component.rules = [rule]
        component.filters = [filter]
        component.prioritizer = prioritizer

        rule.mock(RuleResponse(decision=Decision.ALLOW))
        services.cache.mock("is_url_seen", False)
        services.cache.mock("mark_url_seen", None)
        filter.mock(FilterResponse(decision=Decision.ALLOW))
        prioritizer.mock(PrioritizerResponse(error=Error("Prioritizer failed.", exception=exception)))

        await component.on_start(settings, services)

        error = await component.run(payload, component.process)

        assert error is not None
        assert error.message == "Prioritizer failed."
        assert error.exception is exception
        assert payload.priority == 0
        assert rule.executions == [payload]
        assert filter.executions == [payload]
        assert prioritizer.executions == [payload]
        assert services.database.calls == {
            "on_start": 1,
        }
        assert listener.calls == {
            "component.start": 1,
            "component.error": 1,
            "component.subscribe": 1,
            "rule.start": 1,
            "rule.finish": 1,
            "deduplicator.start": 1,
            "deduplicator.finish": 1,
            "filter.start": 1,
            "filter.finish": 1,
            "prioritizer.start": 1,
            "prioritizer.error": 1,
        }

    async def test_returns_error_when_prioritizer_has_no_result(self, settings, services, listener):
        payload = Payload(URL("https://example.com"))
        rule = FakeRule()
        filter = FakeFilter()
        prioritizer = FakePrioritizer()
        component = Frontier(FakeBroker())
        component.rules = [rule]
        component.filters = [filter]
        component.prioritizer = prioritizer

        rule.mock(RuleResponse(decision=Decision.ALLOW))
        services.cache.mock("is_url_seen", False)
        services.cache.mock("mark_url_seen", None)
        filter.mock(FilterResponse(decision=Decision.ALLOW))
        prioritizer.mock(PrioritizerResponse())

        await component.on_start(settings, services)

        error = await component.run(payload, component.process)

        assert error is not None
        assert error.message == "Prioritizer gave empty response."
        assert error.retriable is True
        assert payload.priority == 0
        assert prioritizer.executions == [payload]
        assert services.database.calls == {
            "on_start": 1,
        }
        assert listener.calls == {
            "component.start": 1,
            "component.error": 1,
            "component.subscribe": 1,
            "rule.start": 1,
            "rule.finish": 1,
            "deduplicator.start": 1,
            "deduplicator.finish": 1,
            "filter.start": 1,
            "filter.finish": 1,
            "prioritizer.start": 1,
            "prioritizer.error": 1,
        }

    async def test_bypasses_deduplication_when_payload_was_already_checked(self, settings, services, listener):
        payload = Payload(URL("https://example.com"), deduplicated=True)
        rule = FakeRule()
        filter = FakeFilter()
        prioritizer = FakePrioritizer()
        component = Frontier(FakeBroker())
        component.rules = [rule]
        component.filters = [filter]
        component.prioritizer = prioritizer

        rule.mock(RuleResponse(decision=Decision.ALLOW))
        filter.mock(FilterResponse(decision=Decision.ALLOW))
        prioritizer.mock(PrioritizerResponse(priority=3))
        services.database.mock("register_url", None)
        services.database.mock("save_domain", None)

        services.database.mock("update_crawl", None)

        await component.on_start(settings, services)

        error = await component.run(payload, component.process)

        assert error is None
        assert payload.priority == 3
        assert services.cache.calls == {
            "on_start": 1,
        }
        assert services.database.calls == {
            "on_start": 1,
            "register_url": 1,
            "update_crawl": 1,
            "save_domain": 1,
        }
        assert listener.calls == {
            "component.start": 1,
            "component.finish": 1,
            "component.subscribe": 1,
            "rule.start": 1,
            "rule.finish": 1,
            "filter.start": 1,
            "filter.finish": 1,
            "prioritizer.start": 1,
            "prioritizer.finish": 1,
            "crawl.pending": 1,
        }

    @pytest.mark.parametrize("priority", [0, 3])
    async def test_registers_accepted_url(self, priority, settings, services, listener, metrics):
        payload = Payload(URL("https://example.com/path"))
        registered_urls = []
        saved_domains = []
        rule = FakeRule()
        filter = FakeFilter()
        prioritizer = FakePrioritizer()
        component = Frontier(FakeBroker())
        component.rules = [rule]
        component.filters = [filter]
        component.prioritizer = prioritizer

        async def register_url(url):
            registered_urls.append(url)

        async def save_domain(domain, bucket):
            saved_domains.append((domain, bucket))

        rule.mock(RuleResponse(decision=Decision.ALLOW))
        services.cache.mock("is_url_seen", False)
        services.cache.mock("mark_url_seen", None)
        filter.mock(FilterResponse(decision=Decision.ALLOW))
        prioritizer.mock(PrioritizerResponse(priority=priority))
        services.database.mock("register_url", register_url)
        services.database.mock("save_domain", save_domain)

        services.database.mock("update_crawl", None)

        await component.on_start(settings, services)

        error = await component.run(payload, component.process)

        bucket = bucketize(payload.url.domain)

        assert error is None
        assert payload.deduplicated is True
        assert payload.crawl_started_at == payload.execution_started_at
        assert registered_urls[0].pending["crawl_started_at"] == payload.crawl_started_at.isoformat()
        assert metrics.registry.get_sample_value("linksurf_pipeline_urls_total", {"stage": "discovered"}) == 1
        assert metrics.registry.get_sample_value("linksurf_pipeline_urls_total", {"stage": "admitted"}) == 1
        assert payload.priority == priority
        assert len(registered_urls) == 1
        registered = registered_urls[0]
        assert registered == URLModel(
            address=payload.url.address,
            hash=payload.url.hash,
            domain=payload.url.domain,
            bucket=bucket,
            priority=priority,
            correlation_id=payload.correlation_id,
            discovered_at=payload.discovered_at,
            crawls=registered.crawls, pending=registered.pending,
        )
        assert len(registered.crawls) == 1
        assert registered.crawls[0].id == payload.crawl_id
        assert registered.crawls[0].status == "pending"
        assert registered.crawls[0].finished_at is None
        assert registered.crawls[0].components[0].component == "Frontier"
        assert registered.crawls[0].components[0].outcome == "success"
        restored = Payload.from_dict(registered.pending)
        assert restored.crawl_id == payload.crawl_id
        assert saved_domains == [(payload.url.domain, bucket)]
        assert rule.executions == [payload]
        assert filter.executions == [payload]
        assert prioritizer.executions == [payload]
        assert services.cache.calls == {
            "on_start": 1,
            "is_url_seen": 1,
            "mark_url_seen": 1,
        }
        assert services.database.calls == {
            "on_start": 1,
            "register_url": 1,
            "update_crawl": 1,
            "save_domain": 1,
        }
        assert listener.calls == {
            "component.start": 1,
            "component.finish": 1,
            "component.subscribe": 1,
            "rule.start": 1,
            "rule.finish": 1,
            "deduplicator.start": 1,
            "deduplicator.finish": 1,
            "filter.start": 1,
            "filter.finish": 1,
            "prioritizer.start": 1,
            "prioritizer.finish": 1,
            "crawl.pending": 1,
        }

    async def test_returns_error_when_url_registration_fails(self, settings, services, listener):
        payload = Payload(URL("https://example.com"))
        exception = RuntimeError("Database unavailable.")
        rule = FakeRule()
        filter = FakeFilter()
        prioritizer = FakePrioritizer()
        component = Frontier(FakeBroker())
        component.rules = [rule]
        component.filters = [filter]
        component.prioritizer = prioritizer

        rule.mock(RuleResponse(decision=Decision.ALLOW))
        services.cache.mock("is_url_seen", False)
        services.cache.mock("mark_url_seen", None)
        filter.mock(FilterResponse(decision=Decision.ALLOW))
        prioritizer.mock(PrioritizerResponse(priority=3))
        services.database.mock("register_url", exception)
        services.database.mock("save_domain", None)

        await component.on_start(settings, services)

        error = await component.run(payload, component.process)

        assert error is not None
        assert error.message == "Database write failed."
        assert error.retriable is True
        assert error.exception is exception
        assert payload.priority == 3
        assert services.database.calls == {
            "on_start": 1,
            "register_url": 1,
            "save_domain": 1,
        }
        assert listener.calls == {
            "component.start": 1,
            "component.error": 1,
            "component.subscribe": 1,
            "rule.start": 1,
            "rule.finish": 1,
            "deduplicator.start": 1,
            "deduplicator.finish": 1,
            "filter.start": 1,
            "filter.finish": 1,
            "prioritizer.start": 1,
            "prioritizer.finish": 1,
        }

    async def test_returns_error_when_domain_registration_fails(self, settings, services, listener):
        payload = Payload(URL("https://example.com"))
        exception = RuntimeError("Database unavailable.")
        rule = FakeRule()
        filter = FakeFilter()
        prioritizer = FakePrioritizer()
        component = Frontier(FakeBroker())
        component.rules = [rule]
        component.filters = [filter]
        component.prioritizer = prioritizer

        rule.mock(RuleResponse(decision=Decision.ALLOW))
        services.cache.mock("is_url_seen", False)
        services.cache.mock("mark_url_seen", None)
        filter.mock(FilterResponse(decision=Decision.ALLOW))
        prioritizer.mock(PrioritizerResponse(priority=3))
        services.database.mock("register_url", None)
        services.database.mock("save_domain", exception)

        await component.on_start(settings, services)

        error = await component.run(payload, component.process)

        assert error is not None
        assert error.message == "Database write failed."
        assert error.retriable is True
        assert error.exception is exception
        assert payload.priority == 3
        assert services.database.calls == {
            "on_start": 1,
            "save_domain": 1,
        }
        assert listener.calls == {
            "component.start": 1,
            "component.error": 1,
            "component.subscribe": 1,
            "rule.start": 1,
            "rule.finish": 1,
            "deduplicator.start": 1,
            "deduplicator.finish": 1,
            "filter.start": 1,
            "filter.finish": 1,
            "prioritizer.start": 1,
            "prioritizer.finish": 1,
        }

    @pytest.mark.parametrize("path, sitemap, admitted", [
        ("/sitemap.xml", True, True),
        ("/articles/POST-SITEMAP2.XML?lang=en", True, True),
        ("/sitemap.txt", True, True),
        ("/articles/part-2.xml.gz", True, True),
        ("/backup.tar.gz", False, False),
        ("/sitemap.html", False, True),
    ])
    async def test_classifies_sitemap_links_before_rules(self, settings, services, path, sitemap, admitted):
        component = Frontier(FakeBroker())
        component.filters = []
        payload = Payload(URL("https://example.com" + path))
        services.cache.mock("is_url_seen", False)
        services.cache.mock("mark_url_seen", None)
        services.cache.mock("get_domain_metrics", None)
        services.database.mock("save_domain", None)
        services.database.mock("register_url", True)
        services.database.mock("update_crawl", True)

        await component.on_start(settings, services)

        assert await component.run(payload, component.process) is None
        assert payload.is_sitemap is sitemap
        assert payload.admitted is admitted

    @pytest.mark.parametrize("locations, expected", [
        (["/relative.xml", "https://[broken", "ftp://example.com/file"], "https://example.com/sitemap.xml"),
        (["https://example.com:invalid/feed", "https://cdn.example.com/map"], "https://cdn.example.com/map"),
    ])
    async def test_fallback_only_when_no_usable_declaration(self, locations, expected):
        broker = FakeBroker()
        component = Frontier(broker)

        await component._publish_sitemaps(Payload(URL("https://example.com/")), locations)

        [(target, _)] = broker.messages["url.process"]
        assert target.url.address == expected
        assert target.is_sitemap
