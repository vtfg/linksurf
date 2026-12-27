import asyncio
import socket
import ssl

import httpx
import pytest
from socksio import ProtocolError as SOCKSProtocolError

import linksurf.observability as obs
from linksurf.common.models import HTTPRequest, HTTPRequestMetadata
from linksurf.services.fetcher import (
    ConnectTimeoutError,
    DNSError,
    HTTPXFetcher,
    MaxRedirectsError,
    ProxyError,
    ProxyProtocolError,
    ReadError,
    ReadTimeoutError,
    ResponseTooLargeError,
    TLSError,
)
from linksurf.utils.geoip import IPInfoClient, IPInfoError


@pytest.mark.parametrize('result', ['success', 'status_error', 'timeout', 'cancelled'])
async def test_ipinfo_requests_are_excluded_from_http_metrics(metrics, listener, result):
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

        assert not any(metric.samples for metric in metrics.http_duration.collect())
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


@pytest.mark.parametrize("resource", ["page", "sitemap"])
async def test_http_metrics_measure_one_fetch_including_redirects(metrics, resource):
    fetcher = HTTPXFetcher()

    def respond(request):
        if request.url.path == '/start':
            return httpx.Response(302, headers={'location': '/end'}, stream=httpx.ByteStream(b'redirect body'))

        return httpx.Response(200, stream=httpx.ByteStream(b'hello'))

    fetcher._client = httpx.AsyncClient(transport=httpx.MockTransport(respond))

    try:
        with obs.observe('Downloader'):
            request = HTTPRequest('https://example.com/start', follow_redirects=True,
                                  metadata=HTTPRequestMetadata('correlation', 'Downloader', resource=resource))
            await fetcher.http(request)

        assert metrics.registry.get_sample_value('linksurf_http_requests_total', {
            'component': 'Downloader', 'status_class': '2xx', 'error_category': 'none', 'status_code': '200',
        }) == 1
        assert metrics.registry.get_sample_value('linksurf_http_requests_total', {
            'component': 'Downloader', 'status_class': '3xx', 'error_category': 'none', 'status_code': '302',
        }) is None
        assert metrics.registry.get_sample_value('linksurf_http_requests_duration_seconds_count', {
            'component': 'Downloader', 'resource': resource,
        }) == 1

        assert metrics.registry.get_sample_value('linksurf_download_bytes_total', {'component': 'Downloader'}) == 5
    finally:
        await fetcher.on_stop()



@pytest.mark.parametrize('failure', ['timeout', 'cancelled', 'redirect_limit'])
async def test_http_failures_are_measured_and_keep_exception_translation(metrics, failure):
    async def respond(request):
        if failure == 'cancelled':
            raise asyncio.CancelledError()

        if failure == 'timeout':
            raise httpx.ReadTimeout('timed out', request=request)

        return httpx.Response(302, headers={'location': '/again'})

    fetcher = HTTPXFetcher()
    fetcher._client = httpx.AsyncClient(transport=httpx.MockTransport(respond), max_redirects=1)
    request = HTTPRequest('https://example.com/start', follow_redirects=True,
                          metadata=HTTPRequestMetadata('correlation', 'Frontier', resource='robots'))
    expected = {'timeout': ReadTimeoutError, 'cancelled': asyncio.CancelledError, 'redirect_limit': MaxRedirectsError}

    try:
        with pytest.raises(expected[failure]):
            await fetcher.http(request)

        categories = {'timeout': 'read_timeout', 'cancelled': 'cancelled', 'redirect_limit': 'redirect_limit'}
        labels = {'component': 'Frontier', 'status_class': 'none', 'status_code': 'none',
                  'error_category': categories[failure]}
        assert metrics.registry.get_sample_value('linksurf_http_requests_total', labels) == 1
        assert metrics.registry.get_sample_value('linksurf_http_requests_duration_seconds_count', {
            'component': 'Frontier', 'resource': 'robots',
        }) == 1
        assert metrics.registry.get_sample_value('linksurf_download_bytes_total', {'component': 'Frontier'}) is None
    finally:
        await fetcher.on_stop()


@pytest.mark.parametrize('failure,translated,category,cause', [
    (httpx.ConnectTimeout('timed out'), ConnectTimeoutError, 'connect_timeout', None),
    (httpx.ConnectError('connection failed'), DNSError, 'dns', socket.gaierror('unknown host')),
    (httpx.ConnectError('connection failed'), TLSError, 'tls', ssl.SSLError('certificate failed')),
    (socket.gaierror('unknown host'), DNSError, 'dns', None),
    (ssl.SSLError('certificate failed'), TLSError, 'tls', None),
    (httpx.ProxyError('proxy failed'), ProxyError, 'proxy', None),
    (SOCKSProtocolError('Malformed reply'), ProxyProtocolError, 'proxy', None),
    (httpx.PoolTimeout('pool timed out'), TimeoutError, 'timeout', None),
    (httpx.WriteTimeout('write timed out'), TimeoutError, 'timeout', None),
    (httpx.ReadError('read failed'), ReadError, 'read', None),
    (ValueError('unexpected failure'), ValueError, 'other', None),
])
async def test_http_classifies_translated_errors_and_preserves_the_cause(
        metrics, listener, failure, translated, category, cause,
):
    if cause is not None:
        transport_error = RuntimeError('transport failure')
        transport_error.__cause__ = cause
        failure.__cause__ = transport_error
    else:
        failure.__cause__ = None

    def respond(request):
        raise failure

    fetcher = HTTPXFetcher()
    fetcher._client = httpx.AsyncClient(transport=httpx.MockTransport(respond))
    request = HTTPRequest('https://example.com/', metadata=HTTPRequestMetadata('correlation', 'Downloader'))

    try:
        with pytest.raises(translated) as caught:
            await fetcher.http(request)

        if translated is type(failure):
            assert caught.value is failure
            assert caught.value.__cause__ is cause
        else:
            assert caught.value.__cause__ is failure

        assert metrics.registry.get_sample_value('linksurf_http_requests_total', {
            'component': 'Downloader', 'status_class': 'none', 'status_code': 'none', 'error_category': category,
        }) == 1
        assert metrics.registry.get_sample_value('linksurf_network_failures_total', {
            'source': 'http', 'category': category,
        }) == 1
        assert metrics.registry.get_sample_value('linksurf_http_requests_duration_seconds_count', {
            'component': 'Downloader', 'resource': 'page',
        }) == 1
        assert listener.calls == {'request': 1}
    finally:
        await fetcher.on_stop()


async def test_download_deadline_covers_streaming_and_records_a_timeout(metrics):
    class SlowBody(httpx.AsyncByteStream):
        def __init__(self):
            self.closed = False
            self.started = False

        async def __aiter__(self):
            self.started = True
            yield b"first chunk"
            await asyncio.Future()

        async def aclose(self):
            self.closed = True

    stream = SlowBody()
    fetcher = HTTPXFetcher()
    fetcher._client = httpx.AsyncClient(transport=httpx.MockTransport(
        lambda request: httpx.Response(200, stream=stream),
    ))
    request = HTTPRequest(
        "https://example.com/",
        timeout=0.02,
        max_bytes=1024,
        metadata=HTTPRequestMetadata("correlation", "Downloader"),
    )

    try:
        with pytest.raises(TimeoutError, match="exceeded its 0.02-second deadline"):
            await asyncio.wait_for(fetcher.http(request), timeout=1)

        assert stream.started
        assert stream.closed
        assert metrics.registry.get_sample_value("linksurf_http_requests_total", {
            "component": "Downloader",
            "status_class": "none",
            "status_code": "none",
            "error_category": "timeout",
        }) == 1
    finally:
        await fetcher.on_stop()


@pytest.mark.parametrize("limit", [3, 4])
async def test_fetch_bounds_streams_without_content_length(limit):
    fetcher = HTTPXFetcher()
    fetcher._client = httpx.AsyncClient(transport=httpx.MockTransport(
        lambda request: httpx.Response(200, stream=httpx.ByteStream(b"body")),
    ))
    request = HTTPRequest("https://example.com/map", max_bytes=limit,
                          metadata=HTTPRequestMetadata("correlation", "Downloader"))

    try:
        if limit < 4:
            with pytest.raises(ResponseTooLargeError):
                await fetcher.http(request)
        else:
            response = await fetcher.http(request)

            assert response.body == b"body"
    finally:
        await fetcher.on_stop()


@pytest.mark.parametrize("recovers", [True, False])
async def test_ipinfo_retries_a_malformed_proxy_reply_once(recovers):
    attempts = []

    def respond(request):
        attempts.append(request.url)

        if len(attempts) == 1 or not recovers:
            raise SOCKSProtocolError("Malformed reply")

        return httpx.Response(200, stream=httpx.ByteStream(b"BR"))

    fetcher = HTTPXFetcher()
    fetcher._client = httpx.AsyncClient(transport=httpx.MockTransport(respond))
    client = IPInfoClient(fetcher, "test-token")

    try:
        if recovers:
            assert await client.lookup("192.0.2.1", "correlation", "Frontier") == "BR"
        else:
            with pytest.raises(ProxyProtocolError):
                await client.lookup("192.0.2.1", "correlation", "Frontier")

        assert len(attempts) == 2
        assert attempts[0] == attempts[1]
    finally:
        await fetcher.on_stop()
