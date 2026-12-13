import asyncio
import socket
import ssl

import httpx


def network_error_category(error: BaseException) -> str:
    """Return a bounded cause without using exception messages as metric labels."""

    cause = error
    visited = set()

    while cause is not None and id(cause) not in visited:
        visited.add(id(cause))

        if isinstance(cause, socket.gaierror):
            return "dns"

        if isinstance(cause, ssl.SSLError):
            return "tls"

        cause = cause.__cause__ or cause.__context__

    if isinstance(error, asyncio.CancelledError):
        return "cancelled"
    if isinstance(error, httpx.ConnectTimeout):
        return "connect_timeout"
    if isinstance(error, httpx.ReadTimeout):
        return "read_timeout"
    if isinstance(error, (httpx.TimeoutException, TimeoutError)):
        return "timeout"
    if isinstance(error, httpx.TooManyRedirects):
        return "redirect_limit"
    if isinstance(error, httpx.ProxyError):
        return "proxy"
    if isinstance(error, httpx.ReadError):
        return "read"
    if isinstance(error, (httpx.ConnectError, ConnectionError, OSError)):
        return "connect"

    return "other"
