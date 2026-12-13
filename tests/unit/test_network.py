import asyncio
import socket
import ssl

import pytest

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
from linksurf.utils.dns import check_domain_availability
from linksurf.utils.network import network_error_category


@pytest.mark.parametrize("error,category", [
    (socket.gaierror("unknown host"), "dns"),
    (ssl.SSLError("certificate failed"), "tls"),
    (DNSError("unknown host"), "dns"),
    (TLSError("certificate failed"), "tls"),
    (ConnectTimeoutError("timeout"), "connect_timeout"),
    (ReadTimeoutError("timeout"), "read_timeout"),
    (TimeoutError("timeout"), "timeout"),
    (MaxRedirectsError("loop"), "redirect_limit"),
    (ProxyError("proxy"), "proxy"),
    (ReadError("read"), "read"),
    (ConnectError("connect"), "connect"),
    (asyncio.CancelledError(), "cancelled"),
    (ValueError("arbitrary detail"), "other"),
])
def test_network_failure_categories_are_bounded(error, category):
    assert network_error_category(error) == category


def test_dns_probe_failures_are_measured_without_changing_the_return_value(metrics, monkeypatch):
    from unittest.mock import MagicMock

    connection = MagicMock()
    connection.__enter__.return_value = connection
    connection.connect.side_effect = socket.gaierror("unknown host")
    monkeypatch.setattr("linksurf.utils.dns._build_socket", lambda proxy: connection)

    assert check_domain_availability("example.invalid") == (False, None)
    assert metrics.registry.get_sample_value("linksurf_network_failures_total", {
        "source": "dns_probe", "category": "dns",
    }) == 1
