import asyncio
import socket
import ssl
import time
from contextlib import nullcontext
from urllib.parse import urlsplit

from httpx import (
    AsyncClient,
    ConnectError as httpxConnectError,
    ConnectTimeout as httpxConnectTimeout,
    ProxyError as httpxProxyError,
    ReadError as httpxReadError,
    ReadTimeout as httpxReadTimeout,
    TimeoutException as httpxTimeoutException,
    TooManyRedirects as httpxTooManyRedirects,
)
from socksio import ProtocolError as SOCKSProtocolError

from linksurf.common.constants import DEFAULT_USER_AGENT, MAX_REDIRECT_DEPTH
from linksurf.common.models import HTTPRequest, HTTPResponse, Redirect
from linksurf.common.settings import Settings
from linksurf.events import RequestEvent
from linksurf.events.bus import EventBus
from linksurf.logger import Logger
from linksurf.observability import metrics
from linksurf.services.base import Service
from linksurf.utils.network import network_error_category

# returns the caller's IP as plain text
PROXY_CHECK_URL = "https://ipv4.webshare.io/"
PROXY_CHECK_TIMEOUT_SECONDS = 10.0

PROXY_ACCEPTED_SCHEMES = ("socks5", "socks5h")


class ConnectError(Exception):
    pass


class DNSError(ConnectError):
    pass


class TLSError(ConnectError):
    pass


class ConnectTimeoutError(Exception):
    pass


class ReadError(Exception):
    pass


class ReadTimeoutError(Exception):
    pass


class ResponseTooLargeError(Exception):
    pass


class MaxRedirectsError(Exception):
    pass


class ProxyError(Exception):
    pass


class ProxyProtocolError(ProxyError):
    pass


class Fetcher(Service):
    NAME = "fetcher"

    async def http(self, request: HTTPRequest) -> HTTPResponse:
        raise NotImplementedError()


class HTTPXFetcher(Fetcher):
    def __init__(self):
        self.user_agent = DEFAULT_USER_AGENT
        self.proxy: str | None = None
        self._client: AsyncClient | None = None

    async def on_start(self, settings: Settings):
        self.user_agent = settings.user_agent
        self.proxy = settings.proxy

        # validated before the client is built, as httpx accepts schemes the crawler cannot use
        if self.proxy is not None:
            self._validate_proxy(self.proxy)

        client = AsyncClient(proxy=self.proxy)
        client.max_redirects = MAX_REDIRECT_DEPTH

        self._client = client

        if self.proxy is not None:
            ip = await self._check_proxy()

            Logger().debug(
                "service.debug",
                service="Fetcher",
                message="Proxy validated and injected.",
                proxy=self.proxy,
                remote_ip=ip,
            )

    @staticmethod
    def _validate_proxy(proxy: str) -> None:
        """
        Frontier's DNS filter uses SOCKS5 remote DNS.
        """

        try:
            parsed = urlsplit(proxy)
            port = parsed.port  # parsing only, raises on a non-numeric port
        except ValueError:
            raise ProxyError(f"Proxy {proxy} is not a valid URL.")

        if parsed.scheme not in PROXY_ACCEPTED_SCHEMES:
            raise ProxyError(f"Proxy {proxy} must be one of {', '.join(PROXY_ACCEPTED_SCHEMES)}.")

        if not parsed.hostname or not port:
            raise ProxyError(f"Proxy {proxy} must define both host and port.")

    async def _check_proxy(self) -> str:
        """
        Confirms traffic really leaves through the proxy, returning the egress IP.
        """

        try:
            response = await self._client.request(
                method="GET", url=PROXY_CHECK_URL, timeout=PROXY_CHECK_TIMEOUT_SECONDS
            )

            response.raise_for_status()
        except Exception:
            raise ProxyError(f"Proxy {self.proxy} is unreachable.")

        proxied_ip = response.text.strip()

        try:
            async with AsyncClient() as client:
                response = await client.request(
                    method="GET", url=PROXY_CHECK_URL, timeout=PROXY_CHECK_TIMEOUT_SECONDS
                )

                direct_ip = response.text.strip()
        except Exception:
            direct_ip = None

        if direct_ip is not None and direct_ip == proxied_ip:
            raise ProxyError(f"Proxy {self.proxy} is being bypassed: requests leave from {direct_ip}.")

        return proxied_ip

    async def on_stop(self):
        if self._client is not None:
            await self._client.aclose()
            self._client = None

    async def http(self, request: HTTPRequest) -> HTTPResponse:
        if self._client is None:
            raise RuntimeError("Service not started.")

        scheme = urlsplit(request.url).scheme

        if scheme not in ["http", "https"]:
            raise ValueError(f"Unsupported scheme: {scheme}")

        proxy = self.proxy

        if proxy:
            request.proxy = proxy

        request.user_agent = self.user_agent

        headers = {
            "User-Agent": self.user_agent,
        }

        start_time = time.perf_counter()
        component = request.metadata.component
        status_class = "none"
        status_code = "none"
        error_category = "other"
        deadline = asyncio.timeout(request.timeout)

        try:
            timer = nullcontext()

            if request.metadata.observe:
                timer = metrics.http_duration.labels(component, request.metadata.resource).time()

            with timer:
                async with (
                    deadline,
                    self._client.stream(
                        method=request.method,
                        url=request.url,
                        headers=headers,
                        timeout=request.timeout,
                        follow_redirects=request.follow_redirects,
                    ) as response,
                ):
                    if request.max_bytes is None:
                        body = await response.aread()
                    else:
                        buffer = bytearray()

                        async for chunk in response.aiter_bytes(chunk_size=65536):
                            if len(buffer) + len(chunk) > request.max_bytes:
                                raise ResponseTooLargeError("Response exceeds the configured byte limit.")

                            buffer.extend(chunk)

                        body = bytes(buffer)

                status_class = f"{response.status_code // 100}xx"
                status_code = str(response.status_code)
                error_category = "none"

                if request.metadata.observe:
                    metrics.download_bytes.labels(component).inc(len(body))
        except asyncio.CancelledError:
            error_category = "cancelled"

            raise
        except Exception as e:
            duration_ms = (time.perf_counter() - start_time) * 1000

            transport_error = e.__cause__ or e
            cause = transport_error.__cause__ or transport_error
            translated_error = cause if isinstance(cause, (socket.gaierror, ssl.SSLError)) else e

            match translated_error:
                case socket.gaierror():
                    error = "DNS lookup failed."
                    exception = DNSError(str(translated_error))
                case ssl.SSLError():
                    error = "TLS error."
                    exception = TLSError(str(translated_error))
                case httpxConnectTimeout():
                    error = "Connection timed out."
                    exception = ConnectTimeoutError(str(e))
                case httpxReadTimeout():
                    error = "Read timed out."
                    exception = ReadTimeoutError(str(e))
                case httpxReadError():
                    error = "Read error."
                    exception = ReadError(str(e))
                case httpxConnectError():
                    error = "Connect error."
                    exception = ConnectError(str(e))
                case httpxTooManyRedirects():
                    error = "Too many redirects."
                    exception = MaxRedirectsError(str(e))
                case SOCKSProtocolError():
                    error = "SOCKS proxy protocol error."
                    exception = ProxyProtocolError(str(e))
                case httpxProxyError():
                    error = "Proxy error."
                    exception = ProxyError(str(e))
                case httpxTimeoutException():
                    error = "Request timed out."
                    exception = TimeoutError(str(e))
                case TimeoutError() if deadline.expired():
                    error = f"Request exceeded its {request.timeout:g}-second deadline."
                    exception = TimeoutError(error)
                case _:
                    error = "Uncaught error."
                    exception = e

            if exception is not e:
                exception.__cause__ = e

            error_category = network_error_category(exception)
            exception_type = type(exception)
            exception_path = f"{exception_type.__module__}.{exception_type.__qualname__}"

            await EventBus().emit(
                RequestEvent(
                    scheme=scheme,
                    url=request.url,
                    method=request.method,
                    duration_ms=duration_ms,
                    error=error,
                    exception_type=exception_path,
                    correlation_id=request.metadata.correlation_id,
                    component=request.metadata.component,
                )
            )

            if exception is e:
                raise

            raise exception from e
        finally:
            if request.metadata.observe:
                metrics.http_requests.labels(component, status_class, error_category, status_code).inc()

                if error_category != "none":
                    metrics.network_failures.labels("http", error_category).inc()

        self._client.cookies.clear()

        elapsed_ms = response.elapsed.total_seconds() * 1000

        await EventBus().emit(
            RequestEvent(
                scheme=scheme,
                url=request.url,
                method=request.method,
                duration_ms=elapsed_ms,
                status_code=response.status_code,
                correlation_id=request.metadata.correlation_id,
                component=request.metadata.component,
            )
        )

        return HTTPResponse(
            url=str(response.url),
            status_code=response.status_code,
            headers=response.headers,
            body=body,
            encoding=response.encoding,
            elapsed_ms=elapsed_ms,
            redirects=[
                Redirect(source=str(r.url), target=str(dest.url), status_code=r.status_code, depth=i)
                for i, (r, dest) in enumerate(zip(response.history, response.history[1:] + [response]))
            ],
            request=request,
        )
