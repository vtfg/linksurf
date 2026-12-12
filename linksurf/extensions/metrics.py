from __future__ import annotations

import asyncio
from threading import Thread
from typing import TYPE_CHECKING
from wsgiref.simple_server import WSGIServer

import prometheus_client

from linksurf.common.settings import Settings
from linksurf.extensions.base import Extension
from linksurf.observability import metrics
from linksurf.services import Services

if TYPE_CHECKING:
    from linksurf.application import Linksurf


class MetricsExtension(Extension):
    """
    Starts a Prometheus server exposing the in-process metrics registry while measuring event loop lag.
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
        self._server: WSGIServer | None = None
        self._thread: Thread | None = None
        self._lag_task: asyncio.Task | None = None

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

    async def measure_lag(self) -> None:
        loop = asyncio.get_running_loop()

        while True:
            expected = loop.time() + 1

            await asyncio.sleep(1)

            metrics.event_loop_lag.set(max(0, loop.time() - expected))

    async def on_stop(self) -> None:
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
