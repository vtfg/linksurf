from unittest.mock import AsyncMock, MagicMock

import pytest

from linksurf.broker.rabbitmq import PUBLISH_BATCH_SIZE, RabbitMQBroker
from linksurf.common.models import Content, HTTPResponseSummary, MimeType, ResourceType, URL
from linksurf.common.payload import Payload
from linksurf.components.parser import Parser
from tests.fakes.broker import FakeBroker


class TestParser:
    async def test_subscribes_with_independent_concurrency(self, settings, services):
        broker = FakeBroker()
        parser = Parser(broker)

        await parser.on_start(settings, services)

        assert {topic: limit for topic, (_, limit) in broker.handlers.items()} == {
            "url.parse.page": 10,
            "url.parse.sitemap": 2,
        }

    @pytest.mark.parametrize("source", [ResourceType.PAGE, ResourceType.SITEMAP])
    @pytest.mark.parametrize("already_seen,expected_confirms", [(False, 2), (True, 0)])
    async def test_counts_rabbitmq_confirms_by_destination_queue(
        self, metrics, services, settings, listener, source, already_seen, expected_confirms,
    ):
        queue = MagicMock(bind=AsyncMock(), consume=AsyncMock())
        channel = MagicMock(set_qos=AsyncMock(), declare_queue=AsyncMock(return_value=queue))
        broker = RabbitMQBroker()
        broker.connection = MagicMock(channel=AsyncMock(return_value=channel))
        broker.exchange = MagicMock(publish=AsyncMock())
        parser = Parser(broker)
        if source is ResourceType.PAGE:
            entries = "".join(f'<a href="/{index}">Link</a>' for index in range(PUBLISH_BATCH_SIZE + 1))
            body = f'<html lang="pt"><body>{entries}</body></html>'.encode()
            response = HTTPResponseSummary(200, {"Content-Type": "text/html"}, "utf-8", 1, len(body), [])
            payload = Payload(URL("https://example.com/"), content=Content("key", MimeType.HTML), response=response)
        else:
            entries = "".join(
                f"<url><loc>https://example.com/{index}</loc></url>" for index in range(PUBLISH_BATCH_SIZE + 1)
            )
            body = f"<urlset>{entries}</urlset>".encode()
            payload = Payload(URL("https://example.com/map"), content=Content("key", MimeType.XML))

        services.blob_storage.mock("download", body)
        services.database.mock("record_language", None)
        services.cache.mock("are_urls_seen", lambda urls: [already_seen] * len(urls))
        await parser.on_start(settings, services)

        assert await parser.parse(payload) is None

        metric = "linksurf_broker_publish_confirm_duration_seconds_count"
        assert (metrics.registry.get_sample_value(metric, {"queue": "url.process"}) or 0) == expected_confirms
        assert metrics.registry.get_sample_value(metric, {"queue": "url.store"}) == 1
        assert [call.kwargs["routing_key"] for call in broker.exchange.publish.await_args_list] == (
            ["url.process"] * expected_confirms + ["url.store"]
        )

    @pytest.mark.parametrize('language,code,expected', [
        ('pt', 'pt', 'pt'), ('en', 'en', 'en'), ('user-controlled-label', 'user', 'unknown'),
        (None, 'pt', 'pt'),
    ])
    async def test_measures_language_and_links_before_filtering(self, metrics, services, settings, listener,
                                                              language, code, expected):
        broker = FakeBroker()
        parser = Parser(broker)
        payload = Payload(URL('https://example.com/'), crawl_id='crawl', content=Content('key', MimeType.HTML),
                          metadata={'language': 'stale'})
        lang_attribute = f' lang="{language}"' if language is not None else ''
        html = (f'<html{lang_attribute}><head><title>Page</title></head><body>'
                '<p>Este artigo explica como os municípios brasileiros protegem suas florestas '
                'e melhoram a qualidade de vida das comunidades locais.</p>'
                '<a href="/next">First</a><a href="/next">Second</a></body></html>').encode()
        payload.response = HTTPResponseSummary(200, {'Content-Type': 'text/html'}, 'utf-8', 1, len(html), [])
        services.blob_storage.mock('download', html)
        services.cache.mock('are_urls_seen', lambda urls: [False] * len(urls))
        services.database.mock('record_language', None)
        await parser.on_start(settings, services)

        error = await parser.parse(payload)

        assert error is None
        assert payload.metadata['language'] == code
        assert metrics.registry.get_sample_value('linksurf_pipeline_urls_total', {'stage': 'parsed'}) == 1
        assert metrics.registry.get_sample_value('linksurf_content_languages_total', {'language': expected}) == 1
        assert metrics.registry.get_sample_value('linksurf_content_links_count', {'resource': 'page'}) == 1
        assert metrics.registry.get_sample_value('linksurf_content_links_sum', {'resource': 'page'}) == 2
        assert len(broker.messages['url.process']) == 1
        assert payload.published is (code == 'pt')
        assert 'text' not in payload.content.extracted

    @pytest.mark.parametrize("body", [
        b"<html/>",
        b"<urlset><url><loc>https://example.com/page</loc></url><url>",
        b'<!DOCTYPE urlset [<!ENTITY test "expansion">]><urlset/>',
        b'<urlset xmlns="urn:unrelated"/>',
        b"\x1f\x8btruncated",
    ])
    async def test_invalid_sitemaps_do_not_publish_partial_results(self, settings, services, body):
        broker = FakeBroker()
        parser = Parser(broker)
        content = Content("key", MimeType.XML)
        payload = Payload(URL("https://example.com/sitemap.xml"), content=content, resource=ResourceType.SITEMAP)

        services.blob_storage.mock("download", body)

        await parser.on_start(settings, services)

        error = await parser.parse(payload)

        assert error.message == "Invalid sitemap."
        assert error.retriable is False
        assert not broker.messages

    @pytest.mark.parametrize("root, entry, resource", [
        ("sitemapindex", "sitemap", ResourceType.SITEMAP),
        ("urlset", "url", ResourceType.PAGE),
    ])
    @pytest.mark.parametrize("source", [ResourceType.PAGE, ResourceType.SITEMAP])
    async def test_sitemap_publishes_cross_domain_targets(self, settings, services, metrics, root, entry, resource, source):
        broker = FakeBroker()
        parser = Parser(broker)
        payload = Payload(URL("https://example.com/map"), resource=source,
                          content=Content("key", MimeType.XML))
        body = f"""
            <{root}>
                <{entry}><loc>https://example.com/map</loc></{entry}>
                <{entry}><loc>https://other.com/target</loc></{entry}>
                <{entry}><loc>https://other.com/target#fragment</loc></{entry}>
            </{root}>
        """

        services.cache.mock("are_urls_seen", lambda urls: [False] * len(urls))
        services.blob_storage.mock("download", body.encode())

        await parser.on_start(settings, services)

        assert await parser.parse(payload) is None

        assert metrics.registry.get_sample_value("linksurf_content_links_count", {"resource": "sitemap"}) == 1
        assert metrics.registry.get_sample_value("linksurf_content_links_sum", {"resource": "sitemap"}) == 3
        assert payload.resource is ResourceType.SITEMAP
        assert payload.published
        assert "language" not in payload.metadata

        [(target, _)] = broker.messages["url.process"]

        assert target.url.address == "https://other.com/target"
        assert target.resource is resource
        assert target.metadata == {}
        assert target.content is None

    async def test_plain_text_page_is_not_a_sitemap(self, settings, services):
        broker = FakeBroker()
        parser = Parser(broker)
        payload = Payload(URL("https://example.com/readme"), content=Content("key", MimeType.TEXT))
        services.blob_storage.mock("download", b"Ordinary text")

        await parser.on_start(settings, services)

        assert await parser.parse(payload) is None
        assert payload.resource is ResourceType.PAGE
        assert not broker.messages

    async def test_deduplicates_sitemap_urls_across_batches(self, settings, services):
        broker = FakeBroker()
        parser = Parser(broker)
        payload = Payload(URL("https://example.com/map"), content=Content("key", MimeType.XML))
        entries = "".join(f"<url><loc>https://example.com/{i}</loc></url>" for i in range(501))
        duplicate = "<url><loc>https://example.com/0#fragment</loc></url>"
        services.blob_storage.mock("download", f"<urlset>{entries}{duplicate}</urlset>".encode())
        services.cache.mock("are_urls_seen", lambda urls: [False] * len(urls))

        await parser.on_start(settings, services)

        assert await parser.parse(payload) is None
        assert services.cache.calls["are_urls_seen"] == 2
        assert [target.url.path for target, _ in broker.messages["url.process"]] == [f"/{i}" for i in range(501)]
        assert payload.content.extracted == {"sitemap": {"is_index": False, "entries": 502}}
