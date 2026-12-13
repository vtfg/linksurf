import asyncio

import httpx
import pytest

import linksurf.observability as obs
from linksurf.common.models import HTTPRequest, HTTPRequestMetadata
from linksurf.services.fetcher import HTTPXFetcher
from linksurf.utils.geoip import IPInfoClient, IPInfoError


@pytest.mark.parametrize('result', ['success', 'status_error', 'timeout', 'cancelled'])
async def test_ipinfo_requests_are_excluded_from_http_metrics(metrics, listener, result):
    from linksurf.services.fetcher import ReadTimeoutError

    def respond(request):
        if result == 'timeout':
            raise httpx.ReadTimeout('timed out', request=request)

        if result == 'cancelled':
            raise asyncio.CancelledError()

        return httpx.Response(403 if result == 'status_error' else 200, stream=httpx.ByteStream(b'BR'))

    fetcher = HTTPXFetcher()
    fetcher._client = httpx.AsyncClient(transport=httpx.MockTransport(respond))
    client = IPInfoClient(fetcher, 'test-token')

    try:
        if result == 'success':
            assert await client.lookup('192.0.2.1', 'correlation', 'Frontier') == 'BR'
        else:
            failure = {'status_error': IPInfoError, 'timeout': ReadTimeoutError, 'cancelled': asyncio.CancelledError}

            with pytest.raises(failure[result]):
                await client.lookup('192.0.2.1', 'correlation', 'Frontier')

        assert metrics.registry.get_sample_value(
            'linksurf_http_requests_duration_seconds_count', {'component': 'Frontier'},
        ) is None
        assert metrics.registry.get_sample_value('linksurf_download_bytes_total', {'component': 'Frontier'}) is None

        samples = [sample for metric in metrics.http_requests.collect() for sample in metric.samples]
        assert not samples
        assert listener.calls.get('request', 0) == (0 if result == 'cancelled' else 1)
    finally:
        await fetcher.on_stop()


@pytest.mark.parametrize('status_code', [200, 301, 403, 404, 500])
async def test_http_metrics_keep_exact_response_status(metrics, status_code):
    fetcher = HTTPXFetcher()
    fetcher._client = httpx.AsyncClient(transport=httpx.MockTransport(
        lambda request: httpx.Response(status_code, stream=httpx.ByteStream(b'body')),
    ))
    request = HTTPRequest('https://example.com/', metadata=HTTPRequestMetadata('correlation', 'Downloader'))

    try:
        response = await fetcher.http(request)

        assert response.status_code == status_code
        assert metrics.registry.get_sample_value('linksurf_http_requests_total', {
            'component': 'Downloader',
            'status_class': f'{status_code // 100}xx',
            'error_category': 'none',
            'status_code': str(status_code),
        }) == 1
    finally:
        await fetcher.on_stop()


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
            'component': 'Downloader', 'status_class': '2xx', 'error_category': 'none', 'status_code': '200',
        }) == 1
        assert metrics.registry.get_sample_value('linksurf_http_requests_total', {
            'component': 'Downloader', 'status_class': '3xx', 'error_category': 'none', 'status_code': '302',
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

        categories = {'timeout': 'read_timeout', 'cancelled': 'cancelled', 'redirect_limit': 'redirect_limit'}
        labels = {'component': 'Frontier', 'status_class': 'none', 'status_code': 'none',
                  'error_category': categories[failure]}
        assert metrics.registry.get_sample_value('linksurf_http_requests_total', labels) == 1
        assert metrics.registry.get_sample_value('linksurf_http_requests_duration_seconds_count', {'component': 'Frontier'}) == 1
        assert metrics.registry.get_sample_value('linksurf_download_bytes_total', {'component': 'Frontier'}) is None
    finally:
        await fetcher.on_stop()
