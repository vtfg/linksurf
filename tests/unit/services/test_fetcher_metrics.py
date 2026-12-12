import asyncio

import httpx
import pytest

import linksurf.observability as obs
from linksurf.common.models import HTTPRequest, HTTPRequestMetadata
from linksurf.services.fetcher import HTTPXFetcher


async def test_http_metrics_measure_one_fetch_including_redirects(metrics):
    fetcher = HTTPXFetcher()

    def respond(request):
        if request.url.path == '/start':
            return httpx.Response(302, headers={'location': '/end'}, stream=httpx.ByteStream(b'redirect body'))

        return httpx.Response(200, stream=httpx.ByteStream(b'hello'))

    fetcher._client = httpx.AsyncClient(transport=httpx.MockTransport(respond))

    try:
        with obs.observe('Downloader'):
            request = HTTPRequest('https://example.com/start', follow_redirects=True,
                                  metadata=HTTPRequestMetadata('correlation', 'Downloader'))
            await fetcher.http(request)

        assert metrics.registry.get_sample_value('linksurf_http_requests_total', {
            'component': 'Downloader', 'status_class': '2xx', 'error_category': 'none',
        }) == 1
        assert metrics.registry.get_sample_value('linksurf_http_requests_total', {
            'component': 'Downloader', 'status_class': '3xx', 'error_category': 'none',
        }) is None
        assert metrics.registry.get_sample_value('linksurf_http_requests_duration_seconds_count', {'component': 'Downloader'}) == 1

        assert metrics.registry.get_sample_value('linksurf_download_bytes_total', {'component': 'Downloader'}) == 5
    finally:
        await fetcher.on_stop()



@pytest.mark.parametrize('failure', ['timeout', 'cancelled', 'redirect_limit'])
async def test_http_failures_are_measured_and_keep_exception_translation(metrics, failure):
    from linksurf.services.fetcher import MaxRedirectsError, ReadTimeoutError

    async def respond(request):
        if failure == 'cancelled':
            raise asyncio.CancelledError()

        if failure == 'timeout':
            raise httpx.ReadTimeout('timed out', request=request)

        return httpx.Response(302, headers={'location': '/again'})

    fetcher = HTTPXFetcher()
    fetcher._client = httpx.AsyncClient(transport=httpx.MockTransport(respond), max_redirects=1)
    request = HTTPRequest('https://example.com/start', follow_redirects=True,
                          metadata=HTTPRequestMetadata('correlation', 'Frontier'))
    expected = {'timeout': ReadTimeoutError, 'cancelled': asyncio.CancelledError, 'redirect_limit': MaxRedirectsError}

    try:
        with pytest.raises(expected[failure]):
            await fetcher.http(request)

        labels = {'component': 'Frontier', 'status_class': 'none',
                  'error_category': 'cancelled' if failure == 'cancelled' else 'error'}
        assert metrics.registry.get_sample_value('linksurf_http_requests_total', labels) == 1
        assert metrics.registry.get_sample_value('linksurf_http_requests_duration_seconds_count', {'component': 'Frontier'}) == 1
        assert metrics.registry.get_sample_value('linksurf_download_bytes_total', {'component': 'Frontier'}) is None
    finally:
        await fetcher.on_stop()
