import asyncio
from unittest.mock import AsyncMock, patch

import pytest

from linksurf.common.models import URL, HTTPRequest, HTTPRequestMetadata, HTTPResponse, HTTPResponseSummary, MimeType
from linksurf.common.payload import Payload
from linksurf.components.base import Decision, LooperComponent
from linksurf.components.downloader import Downloader
from linksurf.components.downloader.filters import ContentLengthFilter, ContentTypeFilter
from linksurf.events.bus import EventBus
from tests.fakes.broker import FakeBroker


async def test_content_type_filter_reads_response_header():
    response = HTTPResponseSummary(200, {"Content-Type": "text/html; charset=utf-8"}, "utf-8", 1, 4, [])
    payload = Payload(URL("https://example.com/"), response=response, metadata={"content_type": "text/plain"})

    result = await ContentTypeFilter(allowed=[MimeType.HTML]).execute(payload)

    assert result.error is None
    assert result.decision is Decision.ALLOW
    assert result.metadata == {"content_type": "text/html"}


@pytest.mark.parametrize("headers, decision, metadata", [
    ({"Content-Length": "4, 4"}, Decision.ALLOW, {"value": 4, "chunked": False}),
    ({"Content-Length": "5"}, Decision.REJECT, {"value": 5, "chunked": False}),
    ({"Transfer-Encoding": "chunked", "Content-Length": "invalid"}, Decision.ALLOW, {"value": None, "chunked": True}),
    ({"Content-Length": "4, 5"}, None, None),
])
async def test_content_length_filter_reads_response_header(headers, decision, metadata):
    response = HTTPResponseSummary(200, headers, "utf-8", 1, 4, [])
    payload = Payload(URL("https://example.com/"), response=response)

    result = await ContentLengthFilter(max_bytes=4).execute(payload)

    assert result.decision is decision
    if metadata is None:
        assert result.error.message == "Invalid content length."
        assert result.error.retriable is False
    else:
        assert result.error is None
        assert result.metadata == {"content_length": metadata}


class TestDownloader:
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
        services.blob_storage.mock("upload", None)

        with patch.object(LooperComponent, "loop", new_callable=AsyncMock):
            await component.on_start(settings, services)

        error = await component.download(payload, asyncio.Lock())

        assert (error is None) == (status_code == 200)
        assert metrics.registry.get_sample_value("linksurf_content_types_total", {"mime_type": mime_type}) == 1
        assert metrics.registry.get_sample_value("linksurf_content_size_bytes_sum") == 4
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
