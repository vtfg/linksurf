import asyncio
from contextlib import asynccontextmanager
from unittest.mock import AsyncMock, MagicMock

import pytest

from linksurf import application
from linksurf.common.models import URL
from linksurf.services.lock import LockOwnershipError


class TestApplication:
    async def test_start_shuts_down_without_entering_broker_loop_when_seed_raises(self, monkeypatch, settings, services):
        broker = MagicMock(connect=AsyncMock(), loop=AsyncMock())
        app = application.Linksurf(settings, services, broker)
        app.listeners = []
        app.extensions = []
        app.components = []
        monkeypatch.setattr(asyncio.get_running_loop(), "add_signal_handler", MagicMock())
        monkeypatch.setattr(services, "connect", AsyncMock())
        monkeypatch.setattr(app.worker, "on_start", AsyncMock())
        monkeypatch.setattr(app.back_queue, "on_start", AsyncMock())
        monkeypatch.setattr(app, "heartbeat", AsyncMock())
        monkeypatch.setattr(app, "seed", AsyncMock(side_effect=RuntimeError("seed failed")))
        monkeypatch.setattr(app, "shutdown", AsyncMock())

        await app.start(application.Seed([]))
        await app._heartbeat_task

        app.seed.assert_awaited_once_with([])
        app.shutdown.assert_awaited_once_with()
        broker.loop.assert_not_awaited()


    @pytest.mark.parametrize("lease_lost", [False, True])
    async def test_seed_renews_the_lease_before_publishing_more_urls(self, monkeypatch, settings, services, lease_lost):
        broker = MagicMock(seed=AsyncMock())
        app = application.Linksurf(settings, services, broker)
        services.cache.mock("are_urls_seen", lambda urls: [False] * len(urls))
        lease = AsyncMock()
        if lease_lost:
            lease.extend.side_effect = LockOwnershipError("lease expired")

        @asynccontextmanager
        async def acquire(*args, **kwargs):
            yield lease

        clock = iter([0, 0, application.SEED_LOCK_RENEW_INTERVAL_SECONDS])
        monkeypatch.setattr(application, "monotonic", lambda: next(clock))
        monkeypatch.setattr(application, "SEED_SEEN_BATCH_SIZE", 1)
        monkeypatch.setattr(services.lock, "acquire", acquire)

        await app.seed([URL("https://example.com/first"), URL("https://example.com/second")])

        lease.extend.assert_awaited_once_with(application.SEED_LOCK_RENEW_INTERVAL_SECONDS)
        assert broker.seed.await_count == (1 if lease_lost else 2)


    async def test_seed_stops_if_publish_does_not_finish(self, monkeypatch, settings, services):
        async def stale_publish(*args):
            await asyncio.Future()

        broker = MagicMock(seed=AsyncMock(side_effect=stale_publish))
        app = application.Linksurf(settings, services, broker)
        services.cache.mock("are_urls_seen", lambda urls: [False] * len(urls))

        @asynccontextmanager
        async def acquire(*args, **kwargs):
            yield AsyncMock()

        monkeypatch.setattr(services.lock, "acquire", acquire)
        monkeypatch.setattr(application, "SEED_PUBLISH_TIMEOUT_SECONDS", 0)
        monkeypatch.setattr(application, "SEED_SEEN_BATCH_SIZE", 1)

        await app.seed([URL("https://example.com/first"), URL("https://example.com/second")])

        broker.seed.assert_awaited_once()


    async def test_seed_only_publishes_unseen_unique_urls(self, monkeypatch, settings, services):
        broker = MagicMock(seed=AsyncMock())
        app = application.Linksurf(settings, services, broker)
        checked = []

        def are_urls_seen(urls):
            paths = [url.path for url in urls]
            checked.append(paths)
            return [path.startswith("/seen") for path in paths]

        @asynccontextmanager
        async def acquire(*args, **kwargs):
            yield AsyncMock()

        services.cache.mock("are_urls_seen", are_urls_seen)
        monkeypatch.setattr(services.lock, "acquire", acquire)
        monkeypatch.setattr(application, "SEED_SEEN_BATCH_SIZE", 3)

        await app.seed([
            URL("https://example.com/seen"),
            URL("https://example.com/first"),
            URL("https://example.com/first#fragment"),
            URL("https://example.com/second"),
            URL("https://example.com/seen-again"),
        ])

        assert checked == [["/seen", "/first", "/second"], ["/seen-again"]]
        broker.seed.assert_awaited_once()
        topic, *payloads = broker.seed.await_args.args
        assert topic == "url.process"
        assert [payload.url.path for payload in payloads] == ["/first", "/second"]
