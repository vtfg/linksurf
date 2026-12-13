import asyncio
import socket
import ssl

import httpx
import pytest

from linksurf.utils.dns import check_domain_availability
from linksurf.utils.network import network_error_category


@pytest.mark.parametrize("error,category", [
    (socket.gaierror("unknown host"), "dns"),
    (ssl.SSLError("certificate failed"), "tls"),
    (httpx.ConnectTimeout("timeout"), "connect_timeout"),
    (httpx.ReadTimeout("timeout"), "read_timeout"),
    (httpx.PoolTimeout("timeout"), "timeout"),
    (httpx.TooManyRedirects("loop"), "redirect_limit"),
    (httpx.ProxyError("proxy"), "proxy"),
    (httpx.ReadError("read"), "read"),
    (httpx.ConnectError("connect"), "connect"),
    (asyncio.CancelledError(), "cancelled"),
    (ValueError("arbitrary detail"), "other"),
])
def test_network_failure_categories_are_bounded(error, category):
    assert network_error_category(error) == category


@pytest.mark.parametrize("cause,category", [(socket.gaierror("DNS failed"), "dns"),
                                           (ssl.SSLError("TLS failed"), "tls")])
def test_wrapped_network_failures_keep_the_underlying_cause(cause, category):
    wrapper = httpx.ConnectError("connection failed")
    wrapper.__cause__ = cause
    cause.__context__ = wrapper

    assert network_error_category(wrapper) == category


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
