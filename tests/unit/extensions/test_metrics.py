import asyncio

import httpx
import pytest

import linksurf.observability as obs
from linksurf.extensions.metrics import MetricsExtension
from linksurf.services.database import PendingWorkStats


async def test_metrics_server_cumulative_and_idempotent_lifecycle(metrics, services):
    services.database.mock('get_pending_work_stats', PendingWorkStats())
    extension = MetricsExtension(None, None, services, port=0, address='127.0.0.1')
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



async def test_partial_metrics_startup_is_safe(metrics, monkeypatch, services):
    def fail(*args, **kwargs):
        raise OSError('port already bound')

    monkeypatch.setattr('linksurf.extensions.metrics.prometheus_client.start_http_server', fail)
    extension = MetricsExtension(None, None, services)
    with pytest.raises(OSError):
        await extension.on_start()
    await extension.on_stop()
    assert extension._server is None and extension._thread is None



async def test_cancelled_metrics_startup_closes_created_server(metrics, monkeypatch, services):
    import threading
    from unittest.mock import Mock
    entered, release = threading.Event(), threading.Event()
    server, thread = Mock(), Mock()

    def start(*args, **kwargs):
        entered.set()
        release.wait(2)
        return server, thread

    monkeypatch.setattr('linksurf.extensions.metrics.prometheus_client.start_http_server', start)
    extension = MetricsExtension(None, None, services)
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


async def test_backlog_snapshot_clears_old_work_and_does_not_sum_workers(metrics, services):
    from datetime import datetime, timedelta, timezone

    services.database.mock('get_pending_work_stats', PendingWorkStats(
        count=12, oldest_started_at=datetime.now(timezone.utc) - timedelta(minutes=5),
    ))
    first = MetricsExtension(None, None, services)
    second = MetricsExtension(None, None, services)

    await first.collect_backlog()
    await second.collect_backlog()

    assert metrics.registry.get_sample_value('linksurf_pending_urls') == 12
    assert 300 <= metrics.registry.get_sample_value('linksurf_pending_oldest_age_seconds') < 302
    assert metrics.registry.get_sample_value('linksurf_backlog_last_collected_timestamp_seconds') > 0

    services.database.mock('get_pending_work_stats', PendingWorkStats())
    await first.collect_backlog()

    assert metrics.registry.get_sample_value('linksurf_pending_urls') == 0
    assert metrics.registry.get_sample_value('linksurf_pending_oldest_age_seconds') == 0


async def test_backlog_collection_recovers_after_failure(metrics, services, monkeypatch):
    import math
    from unittest.mock import Mock

    extension = MetricsExtension(None, None, services)
    services.database.mock('get_pending_work_stats', RuntimeError('unavailable'))
    monkeypatch.setattr('linksurf.extensions.metrics.Logger', Mock())
    sleeps = 0

    async def sleep(interval):
        nonlocal sleeps
        sleeps += 1
        assert interval == 30

        if sleeps == 1:
            assert math.isnan(metrics.registry.get_sample_value('linksurf_pending_urls'))
            services.database.mock('get_pending_work_stats', PendingWorkStats(count=2))
        else:
            raise asyncio.CancelledError()

    monkeypatch.setattr('linksurf.extensions.metrics.asyncio.sleep', sleep)

    with pytest.raises(asyncio.CancelledError):
        await extension.measure_backlog()

    assert metrics.registry.get_sample_value('linksurf_pending_urls') == 2
    assert math.isnan(metrics.registry.get_sample_value('linksurf_pending_oldest_age_seconds'))
