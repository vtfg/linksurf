from __future__ import annotations

import asyncio
import time
from datetime import datetime, timezone
from threading import Thread
from typing import TYPE_CHECKING
from wsgiref.simple_server import WSGIServer

import prometheus_client

from linksurf.common.settings import Settings
from linksurf.extensions.base import Extension
from linksurf.logger import Logger
from linksurf.observability import metrics
from linksurf.services import Services

if TYPE_CHECKING:
    from linksurf.application import Linksurf


class MetricsExtension(Extension):
    """
    Exposes the in-process Prometheus registry and samples event-loop lag and the durable backlog.
    """

    def __init__(
            self,
            application: Linksurf,
            settings: Settings,
            services: Services,
            *,
            port: int = 9100,
            address: str = "0.0.0.0",
    ):
        super().__init__(application, settings, services)

        self.port = port
        self.address = address
        self.database = services.database
        self._server: WSGIServer | None = None
        self._thread: Thread | None = None
        self._lag_task: asyncio.Task | None = None
        self._backlog_task: asyncio.Task | None = None

    async def on_start(self) -> None:
        if self._server is not None:
            return

        startup = asyncio.create_task(
            asyncio.to_thread(
                prometheus_client.start_http_server,
                self.port,
                addr=self.address,
                registry=metrics.registry,
            )
        )

        try:
            self._server, self._thread = await asyncio.shield(startup)
        except asyncio.CancelledError:
            self._server, self._thread = await startup

            await self.on_stop()

            raise

        self._lag_task = asyncio.create_task(self.measure_lag())
        self._backlog_task = asyncio.create_task(self.measure_backlog())

    async def measure_lag(self) -> None:
        loop = asyncio.get_running_loop()

        while True:
            expected = loop.time() + 1

            await asyncio.sleep(1)

            metrics.event_loop_lag.set(max(0, loop.time() - expected))

    async def collect_backlog(self) -> None:
        snapshot = await asyncio.wait_for(self.database.get_pending_work_stats(), timeout=10)
        age = 0

        if snapshot.oldest_started_at is not None:
            age = max(0, (datetime.now(timezone.utc) - snapshot.oldest_started_at).total_seconds())
        elif snapshot.count:
            age = float("nan")

        metrics.pending_urls.set(snapshot.count)
        metrics.pending_oldest_age.set(age)
        metrics.backlog_collected_at.set(time.time())

    async def measure_backlog(self) -> None:
        while True:
            try:
                await self.collect_backlog()
            except Exception:
                metrics.pending_urls.set(float("nan"))
                metrics.pending_oldest_age.set(float("nan"))
                Logger().exception("metrics.backlog_error")

            await asyncio.sleep(30)

    async def on_stop(self) -> None:
        if self._backlog_task is not None:
            self._backlog_task.cancel()

            await asyncio.gather(self._backlog_task, return_exceptions=True)

            self._backlog_task = None

        if self._lag_task is not None:
            self._lag_task.cancel()

            await asyncio.gather(self._lag_task, return_exceptions=True)

            self._lag_task = None

        server, thread = self._server, self._thread
        self._server = None
        self._thread = None

        if server is not None:
            def close():
                server.shutdown()
                server.server_close()
                thread.join(timeout=2)

            await asyncio.to_thread(close)
