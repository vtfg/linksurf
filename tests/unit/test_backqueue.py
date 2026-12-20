import asyncio
from datetime import datetime, timedelta, timezone
from unittest.mock import AsyncMock, patch

import pytest

from linksurf.backqueue import BackQueue, DEFAULT_DOMAIN_DELAY, LOCK_DURATION_SECONDS
from linksurf.common.models import HTTPRequest, HTTPRequestMetadata, HTTPResponse, URL
from linksurf.common.payload import Payload
from linksurf.services.database import DomainStatus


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
async def test_report_sets_domain_lock_deadline(services, status_code, header, expected_delay):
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
