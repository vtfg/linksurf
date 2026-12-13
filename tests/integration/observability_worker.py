"""One isolated pipeline role used by scripts/check_observability.py."""
import asyncio
import os
import signal

from linksurf.backqueue import BackQueue
from linksurf.broker.rabbitmq import RabbitMQBroker
from linksurf.common.settings import Settings
from linksurf.common.constants import BUCKET_COUNT
from linksurf.components.downloader import Downloader
from linksurf.components.frontier import Frontier
from linksurf.components.parser import Parser
from linksurf.components.storage import Storage
from linksurf.extensions.metrics import MetricsExtension
from linksurf.services import Services
from linksurf.services.blob import S3BlobStorage
from linksurf.services.cache import RedisCache
from linksurf.services.database import MongoDatabase
from linksurf.services.fetcher import HTTPXFetcher
from linksurf.services.lock import RedisLock


async def main():
    role = os.environ['CHECK_ROLE']
    services = Services(
        MongoDatabase(os.environ['CHECK_MONGO'], 'linksurf_observability_check'),
        S3BlobStorage('linksurf-check', os.environ['CHECK_S3'], 'minioadmin', 'minioadmin'),
        RedisCache('127.0.0.1', int(os.environ['CHECK_REDIS_PORT'])), HTTPXFetcher(),
        RedisLock('127.0.0.1', int(os.environ['CHECK_REDIS_PORT'])),
    )
    broker = RabbitMQBroker(port=int(os.environ['CHECK_RABBIT_PORT']))
    queue = BackQueue()
    settings = Settings()
    metrics = MetricsExtension(None, settings, services, port=int(os.environ['CHECK_METRICS_PORT']), address='127.0.0.1')
    await services.connect(settings)
    await broker.connect()
    await metrics.on_start()
    if role == 'Frontier':
        component = Frontier(broker)
        # Local fixture avoids country/DNS/robots third-party dependencies.
        component.middlewares = component.filters = []
    elif role == 'Downloader':
        component = Downloader(broker, queue)
        await queue.on_start(services)
        queue.set_buckets(list(range(1, BUCKET_COUNT + 1)))
    elif role == 'Parser':
        component = Parser(broker)
        component.middlewares = component.filters = []
    else:
        component = Storage(broker)
    await component.on_start(settings, services)
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGTERM, signal.SIGINT):
        loop.add_signal_handler(sig, broker.stop)
    print('CHECK_READY', flush=True)
    try:
        await broker.loop()
    finally:
        queue.drain()
        await component.on_stop()
        await broker.disconnect()
        await services.disconnect()
        await metrics.on_stop()


if __name__ == '__main__':
    asyncio.run(main())
