import asyncio
import socket
import ssl


def network_error_category(error: BaseException) -> str:
    """
    Return a bounded cause without using exception messages as metric labels.
    """

    from linksurf.services.fetcher import (
        ConnectError,
        ConnectTimeoutError,
        DNSError,
        MaxRedirectsError,
        ProxyError,
        ReadError,
        ReadTimeoutError,
        TLSError,
    )

    if isinstance(error, (DNSError, socket.gaierror)):
        return "dns"
    if isinstance(error, (TLSError, ssl.SSLError)):
        return "tls"
    if isinstance(error, asyncio.CancelledError):
        return "cancelled"
    if isinstance(error, ConnectTimeoutError):
        return "connect_timeout"
    if isinstance(error, ReadTimeoutError):
        return "read_timeout"
    if isinstance(error, TimeoutError):
        return "timeout"
    if isinstance(error, MaxRedirectsError):
        return "redirect_limit"
    if isinstance(error, ProxyError):
        return "proxy"
    if isinstance(error, ReadError):
        return "read"
    if isinstance(error, (ConnectError, ConnectionError, OSError)):
        return "connect"

    return "other"
