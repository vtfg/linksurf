import asyncio
from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from linksurf.broker.rabbitmq import RabbitMQBroker
from linksurf.common.constants import FIFTY_MEGABYTES_IN_BYTES, TEN_MEGABYTES_IN_BYTES
from linksurf.common.models import (
    HTTPRequest, HTTPRequestMetadata, HTTPResponse, HTTPResponseSummary, MimeType, ResourceType, URL,
)
from linksurf.common.payload import Payload
from linksurf.components.base import Decision, LooperComponent
from linksurf.components.downloader import Downloader
from linksurf.components.downloader.filters import ContentTypeFilter
from linksurf.events.bus import EventBus
from linksurf.services.fetcher import ResponseTooLargeError
from tests.fakes.broker import FakeBroker


class TestContentTypeFilter:
    async def test_content_type_filter_reads_response_header(self):
        response = HTTPResponseSummary(200, {"Content-Type": "text/html; charset=utf-8"}, "utf-8", 1, 4, [])
        payload = Payload(URL("https://example.com/"), response=response, metadata={"content_type": "text/plain"})

        result = await ContentTypeFilter(allowed=[MimeType.HTML]).execute(payload)

        assert result.error is None
        assert result.decision is Decision.ALLOW
        assert result.metadata == {"content_type": "text/html"}


class TestDownloader:
    @pytest.mark.parametrize("content_type", [
        "application/xml", "text/xml", "application/gzip", "application/x-gzip", "application/octet-stream",
        "text/plain",
    ])
    @pytest.mark.parametrize("resource", [ResourceType.PAGE, ResourceType.SITEMAP])
    async def test_allows_sitemap_content_types(self, content_type, resource):
        component = Downloader(FakeBroker(), AsyncMock())
        headers = {"Content-Type": f"{content_type.upper()}; charset=utf-8"}
        response = HTTPResponseSummary(200, headers, "utf-8", 1, 4, [])
        payload = Payload(URL("https://example.com/feed"), response=response, resource=resource)

        result = await component.filters[0].execute(payload)

        assert result.decision is Decision.ALLOW
        assert result.metadata == {"content_type": content_type}

    @pytest.mark.parametrize("resource, content_type, topic", [
        (ResourceType.PAGE, "text/html", "url.parse.page"),
        (ResourceType.SITEMAP, "application/xml", "url.parse.sitemap"),
        (ResourceType.SITEMAP, "text/plain", "url.parse.sitemap"),
        (ResourceType.PAGE, "text/plain", "url.parse.page"),
        (ResourceType.PAGE, "text/xml", "url.parse.page"),
        (ResourceType.PAGE, "application/gzip", "url.parse.page"),
    ])
    async def test_routes_download_to_parser_queue(self, settings, services, metrics, resource, content_type, topic):
        broker = RabbitMQBroker()
        broker.exchange = MagicMock(publish=AsyncMock())
        component = Downloader(broker, AsyncMock())
        payload = Payload(URL("https://example.com/feed"), resource=resource, crawl_id="crawl", priority=4)

        def fetch(request):
            assert request.metadata.resource == resource.value
            assert request.max_bytes == (FIFTY_MEGABYTES_IN_BYTES if payload.is_sitemap else TEN_MEGABYTES_IN_BYTES)

            return HTTPResponse(request.url, 200, {"Content-Type": content_type}, b"body", "utf-8", 1, [], request)

        services.database.mock("activate_crawl", True)
        services.fetcher.mock("http", fetch)
        services.blob_storage.mock("upload", 3)

        with patch.object(LooperComponent, "loop", new_callable=AsyncMock):
            await component.on_start(settings, services)

        assert await component.download(payload, asyncio.Lock()) is None

        broker.exchange.publish.assert_awaited_once()
        publish = broker.exchange.publish.await_args
        message = publish.args[0]
        labels = {"resource": resource.value}

        assert publish.kwargs["routing_key"] == topic
        assert message.priority == 4
        delivered = broker._decode_payloads(message.body)[0]
        assert delivered.to_dict() == payload.to_dict()
        assert delivered.get_metadata("uploaded_blob_bytes") == 3
        assert metrics.registry.get_sample_value("linksurf_content_size_bytes_sum", labels) == 4
        assert metrics.registry.get_sample_value(
            "linksurf_broker_publish_confirm_duration_seconds_count", {"queue": topic},
        ) == 1

    async def test_oversized_download_is_not_retried_or_stored(self, settings, services):
        payload = Payload(URL("https://example.com/"), crawl_id="crawl")
        component = Downloader(FakeBroker(), AsyncMock())

        def fetch(request):
            assert request.max_bytes == TEN_MEGABYTES_IN_BYTES

            raise ResponseTooLargeError()

        services.database.mock("activate_crawl", True)
        services.fetcher.mock("http", fetch)

        with patch.object(LooperComponent, "loop", new_callable=AsyncMock):
            await component.on_start(settings, services)

        error = await component.download(payload, asyncio.Lock())

        assert isinstance(error.exception, ResponseTooLargeError)
        assert error.retriable is False
        assert "upload" not in services.blob_storage.calls

    @pytest.mark.parametrize("status_code,content_type,mime_type", [
        (200, "text/html; charset=utf-8", "text/html"),
        (403, "text/plain", "text/plain"),
        (200, "application/arbitrary-value", "unknown"),
    ])
    async def test_measures_fetched_content_and_successful_downloads(
            self, metrics, settings, services, listener, status_code, content_type, mime_type,
    ):
        payload = Payload(URL("https://example.com/"), crawl_id="crawl")
        component = Downloader(FakeBroker(), AsyncMock())
        component.filters = []
        request = HTTPRequest(payload.url.address, metadata=HTTPRequestMetadata("correlation", "Downloader"))
        response = HTTPResponse(payload.url.address, status_code, {"Content-Type": content_type}, b"body", "utf-8",
                                10, [], request)
        services.database.mock("activate_crawl", True)
        services.fetcher.mock("http", response)
        services.blob_storage.mock("upload", 4)

        with patch.object(LooperComponent, "loop", new_callable=AsyncMock):
            await component.on_start(settings, services)

        error = await component.download(payload, asyncio.Lock())

        assert (error is None) == (status_code == 200)
        assert metrics.registry.get_sample_value("linksurf_content_types_total", {"mime_type": mime_type}) == 1
        assert metrics.registry.get_sample_value("linksurf_content_size_bytes_sum", {"resource": "page"}) == 4
        downloaded = metrics.registry.get_sample_value("linksurf_pipeline_urls_total", {"stage": "downloaded"})
        assert downloaded == (1 if status_code == 200 else 0)

    async def test_missing_crawl_identity_is_not_created(self, settings, services):
        payload = Payload(URL("https://example.com/"))
        back_queue = AsyncMock()
        component = Downloader(FakeBroker(), back_queue)

        with patch.object(LooperComponent, "loop", new_callable=AsyncMock):
            await component.on_start(settings, services)

        error = await component.run(payload, component.download, asyncio.Lock())

        assert error is not None
        assert error.message == "Payload has no scheduled crawl."
        assert error.retriable is False
        assert payload.crawl_id is None
        assert services.database.calls == {
            "on_start": 1,
        }
        assert services.fetcher.calls == {
            "on_start": 1,
        }
        back_queue.complete.assert_awaited_once_with(payload)

    @pytest.mark.parametrize("retrying", [False, True])
    async def test_download_activates_existing_identity(self, settings, services, listener, retrying):
        payload = Payload(URL("https://example.com/"), crawl_id="scheduled-crawl", retrying=retrying)
        exception = RuntimeError("fetch failed")
        back_queue = AsyncMock()
        component = Downloader(FakeBroker(), back_queue)
        activations = []

        async def activate_crawl(hash, crawl_id, *, retrying):
            activations.append((hash, crawl_id, retrying))

            return True

        services.database.mock("activate_crawl", activate_crawl)
        services.database.mock("update_crawl", True)
        services.fetcher.mock("http", exception)
        started = AsyncMock()
        EventBus().on("crawl.start", started)

        with patch.object(LooperComponent, "loop", new_callable=AsyncMock):
            await component.on_start(settings, services)

        error = await component.run(payload, component.download, asyncio.Lock())

        assert error is not None
        assert error.exception is exception
        assert activations == [(payload.url.hash, "scheduled-crawl", retrying)]
        assert payload.crawl_id == "scheduled-crawl"
        assert started.await_args.args[0].id == "scheduled-crawl"
        assert services.database.calls == {
            "on_start": 1,
            "activate_crawl": 1,
            "update_crawl": 1,
        }
        assert services.fetcher.calls == {
            "on_start": 1,
            "http": 1,
        }
        assert listener.calls == {
            "component.start": 1,
            "crawl.start": 1,
            "component.error": 1,
            "crawl.finish": 1,
        }
        back_queue.report.assert_awaited_once_with(payload, None, exception=exception)

    async def test_ineligible_crawl_is_not_downloaded(self, settings, services, listener):
        payload = Payload(URL("https://example.com/"), crawl_id="finished-crawl")
        back_queue = AsyncMock()
        component = Downloader(FakeBroker(), back_queue)

        services.database.mock("activate_crawl", False)
        services.database.mock("update_crawl", False)

        with patch.object(LooperComponent, "loop", new_callable=AsyncMock):
            await component.on_start(settings, services)

        error = await component.run(payload, component.download, asyncio.Lock())

        assert error is None
        assert payload.crawl_id == "finished-crawl"
        assert services.database.calls == {
            "on_start": 1,
            "activate_crawl": 1,
            "update_crawl": 1,
        }
        assert services.fetcher.calls == {
            "on_start": 1,
        }
        assert listener.calls == {
            "component.start": 1,
            "component.finish": 1,
        }
        back_queue.complete.assert_awaited_once_with(payload)

    async def test_sitemap_redirect_preserves_resource(self, settings, services):
        broker = FakeBroker()
        downloader = Downloader(broker, AsyncMock())
        payload = Payload(URL("https://example.com/map"), resource=ResourceType.SITEMAP, crawl_id="crawl")

        def redirect(request):
            assert request.max_bytes == FIFTY_MEGABYTES_IN_BYTES

            return HTTPResponse(request.url, 301, {"Location": "/new"}, b"", "utf-8", 1, [], request)

        services.database.mock("activate_crawl", True)
        services.fetcher.mock("http", redirect)

        with patch.object(LooperComponent, "loop", new_callable=AsyncMock):
            await downloader.on_start(settings, services)

        error = await downloader.download(payload, asyncio.Lock())

        assert error is None

        target, _ = broker.messages["url.process"][0]

        assert target.is_sitemap
        assert target.url.path == "/new"
        assert target.content is None
