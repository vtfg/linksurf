import asyncio
import gzip
from datetime import datetime, timedelta, timezone
from unittest.mock import AsyncMock, patch

import pytest

from linksurf.backqueue import BackQueue, DEFAULT_DOMAIN_DELAY, LOCK_DURATION_SECONDS
from linksurf.common.models import HTTPRequest, HTTPRequestMetadata, HTTPResponse, ResourceType, URL
from linksurf.common.payload import Payload
from linksurf.components.base import LooperComponent
from linksurf.components.downloader import Downloader
from linksurf.components.frontier import Frontier
from linksurf.components.frontier.filters import RobotsExclusionFilter
from linksurf.components.parser import Parser
from linksurf.services.database import DomainStatus
from linksurf.utils.hashing import bucketize
from tests.fakes.broker import FakeBroker


class TestBackQueue:
    async def test_next_dispatches_ready_work_before_refilling_domains(self, services):
        queue = BackQueue()
        await queue.on_start(services)
        services.cache.mock("get_domain_release_time", None)
        refill = AsyncMock(return_value=False)
        payload = Payload(URL("https://example.com/ready"))

        async with queue.lock:
            await queue.put(payload)

        with patch.object(queue, "_enqueue_new_domains", refill):
            selected, _ = await queue.next()

        assert selected is payload
        refill.assert_not_awaited()

    async def test_refills_multiple_ranked_domains_up_to_available_capacity(self, services, monkeypatch):
        queue = BackQueue()

        await queue.on_start(services)

        monkeypatch.setattr("linksurf.backqueue.MAX_ACTIVE_DOMAINS", 3)
        services.cache.mock("get_domain_release_time", None)
        services.database.mock("get_excluded_domains", ["blocked.example"])

        existing = Payload(URL("https://existing.example/"))
        high = Payload(URL("https://high.example/"))
        low = Payload(URL("https://low.example/"))
        buckets = sorted({bucketize(payload.url.domain) for payload in (existing, high, low)})

        queue.set_buckets(buckets)

        refill = AsyncMock(return_value=[(high.url.domain, [high]), (low.url.domain, [low])])

        services.database.mock("get_pending_domain_batches", refill)

        async with queue.lock:
            await queue.put(existing)

        assert await queue._enqueue_new_domains()
        assert not await queue._enqueue_new_domains()

        refill.assert_awaited_once_with(
            [existing.url.domain, "blocked.example"],
            buckets,
            domain_limit=2,
            urls_per_domain=5,
        )

        assert list(queue.queues) == [existing.url.domain, high.url.domain, low.url.domain]

    @pytest.mark.parametrize("status_code, header, expected_delay", [
        (429, " 120\t", 120),
        (503, "Tue, 01 Jan 2030 00:05:00 GMT", 300),
        (503, "Tue Jan  1 00:05:00 2030", 300),
        (429, "0", DEFAULT_DOMAIN_DELAY),
        (503, "172800", 172800),
        (429, None, LOCK_DURATION_SECONDS),
        (429, "invalid", LOCK_DURATION_SECONDS),
        (429, "-60", LOCK_DURATION_SECONDS),
        (503, "9" * 100, LOCK_DURATION_SECONDS),
        (503, "Mon, 31 Dec 2029 23:59:00 GMT", LOCK_DURATION_SECONDS),
        (403, "120", LOCK_DURATION_SECONDS),
    ])
    async def test_report_sets_domain_lock_deadline(self, services, status_code, header, expected_delay):
        now = datetime(2030, 1, 1, tzinfo=timezone.utc)
        payload = Payload(URL("https://example.com/"))
        headers = {"ReTrY-AfTeR": header} if header is not None else {}
        request = HTTPRequest(payload.url.address, metadata=HTTPRequestMetadata(payload.correlation_id, "Downloader"))
        response = HTTPResponse(payload.url.address, status_code, headers, b"", None, 10, [], request)

        lock_domain = AsyncMock(return_value=DomainStatus.LOCKED)
        services.database.mock("lock_domain", lock_domain)
        services.cache.mock("get_domain_release_time", None)

        back_queue = BackQueue()

        await back_queue.on_start(services)

        back_queue.drain()

        async with back_queue.lock:
            await back_queue.put(payload)

        payload, lock = await back_queue.next()

        async with lock:
            with patch("linksurf.backqueue.datetime", wraps=datetime) as clock:
                clock.now.return_value = now

                await back_queue.report(payload, response)

            until = now + timedelta(seconds=expected_delay)

            lock_domain.assert_awaited_once_with(payload.url.domain, until, f"Received status {status_code}")

            assert back_queue.release_times[payload.url.domain] == until.timestamp()

        await asyncio.sleep(0)

        assert payload.url.domain not in back_queue.queues

    async def test_sitemap_discovery_through_back_queue(self, settings, services, listener):
        broker = FakeBroker()
        frontier = Frontier(broker)
        frontier.filters = [RobotsExclusionFilter()]
        queue = BackQueue()
        downloader = Downloader(broker, queue)
        parser = Parser(broker)
        records = {}
        admitted = []
        blobs = {}

        def fetch(request):
            if request.url.endswith("/robots.txt"):
                body = (
                    b"User-agent: *\nDisallow: /private\n"
                    b"Sitemap: https://example.com/index\nSitemap: https://example.com/index\n"
                )
                content_type = "text/plain"
            elif request.url.endswith("/index"):
                body = b"<sitemapindex><sitemap><loc>https://example.com/pages.xml.gz</loc></sitemap></sitemapindex>"
                content_type = "application/xml"
            else:
                body = gzip.compress(b"""
                    <urlset xmlns="http://www.sitemaps.org/schemas/sitemap/0.9" xmlns:image="urn:images">
                        <url>
                            <loc>https://example.com/page?a=1&amp;b=2</loc>
                            <lastmod>2026-12-20</lastmod>
                            <image:image><image:loc>https://example.com/image</image:loc></image:image>
                        </url>
                        <url><loc>https://example.com/page?b=2&amp;a=1</loc></url>
                        <url><loc>https://example.com/private</loc></url>
                        <url><loc>https://example.com:invalid/</loc></url>
                        <url><loc>https://example.com/seen</loc></url>
                    </urlset>
                """)
                content_type = "application/gzip"

            return HTTPResponse(request.url, 200, {"Content-Type": content_type}, body, "utf-8", 1, [], request)

        services.lock.mock("acquire", lambda *args, **kwargs: asyncio.Lock())
        services.cache.mock("get_domain_robots_txt", records.get)
        services.cache.mock("save_domain_robots_txt", records.__setitem__)
        services.cache.mock("is_url_seen", False)
        services.cache.mock("mark_url_seen", None)
        services.cache.mock("are_urls_seen", lambda urls: [url.path == "/seen" for url in urls])
        services.cache.mock("get_domain_metrics", None)
        services.cache.mock("get_domain_release_time", None)
        services.database.mock("save_domain", None)
        services.database.mock("register_url", admitted.append)
        services.database.mock("update_crawl", True)
        services.database.mock("activate_crawl", True)
        services.database.mock("unlock_domain", None)
        services.database.mock("get_excluded_domains", [])
        services.database.mock(
            "get_pending_domain_batches",
            lambda excluded, buckets, **kwargs: [] if excluded else [
                ("example.com", [Payload.from_dict(admitted[-1].pending)]),
            ],
        )
        def upload(body, key, **kwargs):
            blobs[key] = body

            return len(body)

        services.blob_storage.mock("upload", upload)
        services.blob_storage.mock("download", blobs.get)
        services.fetcher.mock("http", fetch)

        await frontier.on_start(settings, services)
        await parser.on_start(settings, services)
        await queue.on_start(services)

        with patch.object(LooperComponent, "loop", new_callable=AsyncMock):
            await downloader.on_start(settings, services)

        # A denied seed can still advertise an allowed sitemap.
        error = await frontier.run(Payload(URL("https://example.com/private/seed")), frontier.process)

        assert error is None
        assert services.fetcher.calls["http"] == 1
        assert [model.address for model in admitted] == ["https://example.com/index"]

        for path in ("/index", "/pages.xml.gz"):
            queue.set_buckets([bucketize("example.com")])
            payload, lock = await asyncio.wait_for(queue.next(), timeout=1)
            queue.set_buckets([])

            assert payload.url.path == path
            assert payload.resource is ResourceType.SITEMAP
            assert payload.content is None

            error = await downloader.run(payload, downloader.download, lock)

            await asyncio.sleep(0)

            assert error is None
            assert payload.content.key in blobs
            assert payload.resource is ResourceType.SITEMAP
            assert payload.content.extracted["sitemap"]["is_index"] == (path == "/index")

        assert services.fetcher.calls["http"] == 3
        assert len(broker.messages["url.store"]) == 2
        assert "record_language" not in services.database.calls
        assert len(admitted) == 3
        assert admitted[-1].address == "https://example.com/page?a=1&b=2"
        assert "lastmod" not in admitted[-1].pending["metadata"]
        assert Payload.from_dict(admitted[-1].pending).is_sitemap is False
