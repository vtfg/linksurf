import asyncio

import httpx
import pytest

import linksurf.observability as obs
from linksurf.extensions.metrics import MetricsExtension


async def test_metrics_server_cumulative_and_idempotent_lifecycle(metrics):
    extension = MetricsExtension(None, None, None, port=0, address='127.0.0.1')
    await extension.on_stop()
    await extension.on_start()
    await extension.on_start()
    port = extension._server.server_port
    thread = extension._thread
    with obs.observe('Parser'):
        pass
    async with httpx.AsyncClient() as client:
        first = (await client.get(f'http://127.0.0.1:{port}/metrics')).text
        second = (await client.get(f'http://127.0.0.1:{port}/metrics')).text
    assert 'linksurf_component_executions_total{component="Parser",outcome="success"} 1.0' in first
    assert 'linksurf_component_executions_total{component=\"Parser\",outcome=\"success\"} 1.0' in second
    await extension.on_stop()
    await extension.on_stop()
    assert not thread.is_alive()



async def test_partial_metrics_startup_is_safe(metrics, monkeypatch):
    def fail(*args, **kwargs):
        raise OSError('port already bound')

    monkeypatch.setattr('linksurf.extensions.metrics.prometheus_client.start_http_server', fail)
    extension = MetricsExtension(None, None, None)
    with pytest.raises(OSError):
        await extension.on_start()
    await extension.on_stop()
    assert extension._server is None and extension._thread is None



async def test_cancelled_metrics_startup_closes_created_server(metrics, monkeypatch):
    import threading
    from unittest.mock import Mock
    entered, release = threading.Event(), threading.Event()
    server, thread = Mock(), Mock()

    def start(*args, **kwargs):
        entered.set()
        release.wait(2)
        return server, thread

    monkeypatch.setattr('linksurf.extensions.metrics.prometheus_client.start_http_server', start)
    extension = MetricsExtension(None, None, None)
    task = asyncio.create_task(extension.on_start())
    try:
        await asyncio.to_thread(entered.wait, 1)
        task.cancel()
        release.set()
        with pytest.raises(asyncio.CancelledError):
            await task
        server.shutdown.assert_called_once()
        server.server_close.assert_called_once()
        thread.join.assert_called_once()
        await extension.on_stop()
    finally:
        release.set()
