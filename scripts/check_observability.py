"""Controlled four-process crawl, real dependencies and cumulative worker metrics.

Run: poetry run python scripts/check_observability.py
Requires Docker. Creates only temporary named containers; never reads .env.
"""
from __future__ import annotations

import asyncio
import json
import os
from pathlib import Path
import signal
import socket
import subprocess
import sys
import tempfile
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from uuid import uuid4

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from prometheus_client.parser import text_string_to_metric_families
from pymongo import AsyncMongoClient
import httpx

from linksurf.broker.rabbitmq import RabbitMQBroker
from linksurf.common.models import URL, Crawl, ComponentExecution, CrawlStatus
from linksurf.common.payload import Payload
from linksurf.common.settings import Settings
from linksurf.services.database import MongoDatabase
from linksurf.utils.hashing import bucketize



class Receiver(BaseHTTPRequestHandler):
    def log_message(self, *args):
        pass



    def do_GET(self):
        if self.path == '/redirect':
            self.send_response(302)
            self.send_header('Location', '/target')
            body = b''
        else:
            self.send_response(200)
            body = ('<html><head><title>Teste</title></head><body>'
                    '<p>Este documento local verifica o rastreamento do processo de coleta de paginas.</p>'
                    + ('<a href="/child">pagina descoberta</a>' if self.path == '/seed' else '')
                    + '</body></html>').encode()
            self.send_header('Content-Type', 'text/html; charset=utf-8')
        self.send_header('Content-Length', str(len(body)))
        self.end_headers()
        self.wfile.write(body)


def docker(*args):
    return subprocess.check_output(['docker', *args], text=True, stderr=subprocess.STDOUT).strip()


def container_port(name, port):
    return int(docker('port', name, str(port)).split(':')[-1])


def free_port():
    with socket.socket() as sock:
        sock.bind(('127.0.0.1', 0))
        return sock.getsockname()[1]


async def wait_for(predicate, description, timeout=60):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        try:
            value = await predicate()
            if value:
                return value
        except (OSError, httpx.HTTPError):
            pass
        await asyncio.sleep(.2)
    raise AssertionError('Timed out waiting for ' + description)


async def verify_persistence(database, original):
    """Check actual MongoDB ordering, pending work and crawl activation."""
    from datetime import datetime, timedelta, timezone
    from types import SimpleNamespace
    from unittest.mock import AsyncMock

    from linksurf.backqueue import BackQueue
    from linksurf.services.database import URLModel

    crawl = original['crawls'][0]
    url_hash = original['hash']
    now = datetime.now(timezone.utc)
    later = ComponentExecution('Parser', [], None, [], started_at=now, finished_at=now, outcome='success')
    older = ComponentExecution('Parser', [], None, [], started_at=now - timedelta(seconds=1),
                               finished_at=now - timedelta(seconds=1), outcome='error')

    await database.update_crawl(crawl['id'], later, {'status': 'in_progress'})
    await database.update_crawl(crawl['id'], older, {'status': 'errored'})

    stored = await database._database.urls.find_one({'hash': url_hash})
    assert stored['crawls'][0]['status'] == 'succeeded'
    assert next(item for item in stored['crawls'][0]['components'] if item['component'] == 'Parser')['outcome'] == 'success'

    recrawl = Crawl()

    await database.start_crawl(url_hash, recrawl)
    await database.start_crawl(url_hash, recrawl)

    stored = await database._database.urls.find_one({'hash': url_hash})
    assert sum(item['id'] == recrawl.id for item in stored['crawls']) == 1
    assert stored['pending']['crawl_id'] == recrawl.id

    pending = Payload(URL('http://continuity.test/'), crawl_id=uuid4().hex)
    model = URLModel(pending.url.address, pending.url.hash, pending.url.domain,
                     bucketize(pending.url.domain), 0, pending.correlation_id,
                     crawls=[Crawl(id=pending.crawl_id)], pending=pending.to_dict())

    await database.register_url(model)
    await database.register_url(model)

    stored = await database._database.urls.find_one({'hash': model.hash})
    assert stored['pending']['crawl_id'] == pending.crawl_id
    assert await database.activate_crawl(model.hash, pending.crawl_id)

    await database.register_url(model)

    active = await database._database.urls.find_one({'hash': model.hash})
    assert active['pending'] is None
    assert active['crawls'] == [{**stored['crawls'][0], 'status': CrawlStatus.IN_PROGRESS.value}]

    unscheduled = URL('http://unscheduled.test/')

    await database._database.urls.insert_one({
        'address': unscheduled.address, 'hash': unscheduled.hash, 'domain': unscheduled.domain,
        'bucket': bucketize(unscheduled.domain), 'priority': 0, 'correlation_id': 'unscheduled',
        'crawls': [], 'discovered_at': now,
    })

    assert not await database.activate_crawl(unscheduled.hash, uuid4().hex)
    assert not await database.get_domain_urls(unscheduled.domain, 1)
    assert unscheduled.domain not in await database.get_distinct_domains([], [bucketize(unscheduled.domain)], 100)
    assert (await database._database.urls.find_one({'hash': unscheduled.hash}))['crawls'] == []

    await database._database.urls.update_one({'hash': model.hash}, {'$set': {'pending': stored['pending']}})

    queue = BackQueue()
    cache = AsyncMock()
    cache.get_domain_release_time.return_value = None

    await queue.on_start(SimpleNamespace(database=database, cache=cache))

    queue.set_buckets([bucketize(model.domain)])
    assert await queue._enqueue_new_domain()
    restored, _ = await queue.next()
    assert restored.to_dict() == pending.to_dict()


async def main():
    prefix = 'linksurf-obs-check-' + uuid4().hex[:8]
    containers, processes, logs = [], [], []
    receiver = ThreadingHTTPServer(('127.0.0.1', 0), Receiver)
    thread = threading.Thread(target=receiver.serve_forever, daemon=True)
    thread.start()
    base = f'http://127.0.0.1:{receiver.server_port}'
    client = AsyncMongoClient()
    try:
        ports = {}
        specs = [('mongo', 'mongo:latest', 27017, []),
                 ('redis', 'redis:latest', 6379, []),
                 ('rabbit', 'rabbitmq:4-management', 5672, []),
                 ('s3', 'minio/minio:latest', 9000,
                  ['-e', 'MINIO_ROOT_USER=minioadmin', '-e', 'MINIO_ROOT_PASSWORD=minioadmin'])]
        for role, image, port, options in specs:
            name = prefix + '-' + role
            docker('run', '-d', '--rm', '--name', name, '-p', f'127.0.0.1::{port}', *options,
                   image, *(['server', '/data'] if role == 's3' else []))
            containers.append(name)
            ports[role] = container_port(name, port)
        await client.close()
        mongo_uri = f'mongodb://127.0.0.1:{ports["mongo"]}'
        client = AsyncMongoClient(mongo_uri, serverSelectionTimeoutMS=500, tz_aware=True)
        async def dependencies_ready():
            try:
                await client.admin.command('ping')
                async with httpx.AsyncClient() as http:
                    return (await http.get(f'http://127.0.0.1:{ports["s3"]}/minio/health/ready')).status_code == 200
            except Exception:
                return False
        await wait_for(dependencies_ready, 'MongoDB and S3')
        # RabbitMQ may take a few more seconds than MongoDB to boot.
        async def rabbit_ready():
            try:
                broker = RabbitMQBroker(port=ports['rabbit'])
                await broker.connect()
                await broker.disconnect()
                return True
            except Exception:
                return False
        await wait_for(rabbit_ready, 'RabbitMQ')
        metric_ports = []
        for role in ('Frontier', 'Downloader', 'Parser', 'Storage'):
            port = free_port()
            metric_ports.append(port)
            env = {**os.environ, 'PYTHONPATH': str(ROOT), 'CHECK_ROLE': role,
                   'CHECK_MONGO': mongo_uri, 'CHECK_REDIS_PORT': str(ports['redis']),
                   'CHECK_RABBIT_PORT': str(ports['rabbit']), 'CHECK_S3': f'http://127.0.0.1:{ports["s3"]}',
                   'CHECK_METRICS_PORT': str(port)}
            log = tempfile.TemporaryFile(mode='w+')
            logs.append(log)
            processes.append(subprocess.Popen([sys.executable, '-m', 'tests.integration.observability_worker'], cwd=ROOT, env=env, stdout=log, stderr=log))
        async def workers_ready():
            for process, log in zip(processes, logs):
                if process.poll() is not None:
                    log.seek(0)
                    raise AssertionError(log.read())
                log.seek(0)
                if 'CHECK_READY' not in log.read():
                    return False
            return True
        await wait_for(workers_ready, 'four worker processes')
        broker = RabbitMQBroker(port=ports['rabbit'])
        await broker.connect()
        seed = Payload(URL(base + '/seed'))
        redirect = Payload(URL(base + '/redirect'))
        await broker.seed('url.process', seed)
        await broker.seed('url.process', redirect)
        await broker.seed('url.process', Payload(URL(base + '/file.pdf')))
        await broker.seed('url.process', Payload(URL(base + '/seed')))
        collection = client.linksurf_observability_check.urls
        async def crawls_finished():
            docs = await collection.find().to_list(None)
            return docs if len(docs) == 4 and all(doc['crawls'][-1]['status'] in {'succeeded', 'redirected'} for doc in docs) else None
        documents = await wait_for(crawls_finished, 'seed, discovered URL, redirect and target crawls')
        assert not await collection.find_one({'address': base + '/file.pdf'})
        # All four processes expose independent cumulative registries.
        async with httpx.AsyncClient() as http:
            scrapes = [(await http.get(f'http://127.0.0.1:{port}/metrics')).text for port in metric_ports]
        totals = {}
        for scrape in scrapes:
            for family in text_string_to_metric_families(scrape):
                for item in family.samples:
                    if item.name == 'linksurf_component_executions_total':
                        totals[item.labels['component']] = totals.get(item.labels['component'], 0) + item.value
        assert all(totals.get(role, 0) >= 1 for role in ('Frontier', 'Downloader', 'Parser', 'Storage'))
        # Drain the workers before checking persisted crawl histories.
        for process in processes:
            process.send_signal(signal.SIGTERM)
        for process in processes:
            assert await asyncio.to_thread(process.wait, timeout=15) == 0
        for document in documents:
            crawl = document['crawls'][0]
            assert {item['component'] for item in crawl['components']} >= {'Frontier', 'Downloader'}
            assert all(item['outcome'] == 'success' for item in crawl['components'])
            if crawl['status'] == 'succeeded':
                assert {item['component'] for item in crawl['components']} == {'Frontier', 'Downloader', 'Parser', 'Storage'}
                downloader = next(item for item in crawl['components'] if item['component'] == 'Downloader')
                assert downloader['filters'][0] == {
                    'name': 'ContentTypeHeaderFilter', 'outcome': 'success', 'metadata': {'content_type': 'text/html'},
                }
        database = MongoDatabase(mongo_uri, 'linksurf_observability_check')
        await database.on_start(Settings())
        await verify_persistence(database, next(doc for doc in documents if doc['address'] == base + '/seed'))
        await database.on_stop()
        await broker.disconnect()
        print(json.dumps({'workers': 4, 'crawls': len(documents), 'component_attempts': totals,
                          'persistence': 'verified'}, indent=2))
    except Exception:
        for log in logs:
            log.seek(0)
            print(log.read()[-6000:], file=sys.stderr)
        raise
    finally:
        for process in processes:
            if process.poll() is None:
                process.terminate()
                try:
                    process.wait(timeout=10)
                except subprocess.TimeoutExpired:
                    process.kill()
                    process.wait()
        await client.close()
        for name in reversed(containers):
            docker('rm', '-f', name)
        receiver.shutdown()
        receiver.server_close()
        thread.join(timeout=2)
        for log in logs:
            log.close()


if __name__ == '__main__':
    asyncio.run(main())
