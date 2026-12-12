import asyncio
from unittest.mock import AsyncMock, patch

import pytest

from linksurf.common.models import URL
from linksurf.common.payload import Payload
from linksurf.components.base import LooperComponent
from linksurf.components.downloader import Downloader
from linksurf.events.bus import EventBus
from tests.fakes.broker import FakeBroker


class TestDownloader:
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
