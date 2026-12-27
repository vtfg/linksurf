from datetime import datetime, timezone
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock

import pytest
from pymongo.errors import DuplicateKeyError

from linksurf.common.models import ComponentExecution, Crawl
from linksurf.services.database import MongoDatabase, URLModel


class TestMongoDatabase:
    async def test_update_crawl_uses_url_hash_and_guards_crawl_id(self):
        database = MongoDatabase("mongodb://unused")
        database._database = MagicMock()
        collection = database._database.__getitem__.return_value
        collection.find_one_and_update = AsyncMock(return_value=None)
        execution = ComponentExecution(component="Downloader", rules=[], deduplicator=None, filters=[])

        assert await database.update_crawl("missing-crawl", execution, {}, url_hash="url-hash") is False

        query, _ = collection.find_one_and_update.await_args.args
        assert query == {"hash": "url-hash", "crawls.id": "missing-crawl"}

    @pytest.mark.parametrize('result', ['inserted', 'duplicate', 'failed'])
    async def test_admission_metrics_distinguish_handled_duplicates_from_failures(self, metrics, result):
        database = MongoDatabase('mongodb://unused')
        database._client = MagicMock()
        collection = AsyncMock()
        database._database = MagicMock()
        database._database.__getitem__.return_value = collection
        model = URLModel('https://example.com', 'hash', 'example.com', 0, 1, 'correlation', crawls=[Crawl(id='crawl')])
        collection.update_one.return_value = SimpleNamespace(upserted_id='new')
        collection.find_one.return_value = {'crawls': [{'id': 'crawl'}]}

        if result == 'duplicate':
            collection.update_one.side_effect = DuplicateKeyError('concurrent admission')
        elif result == 'failed':
            collection.update_one.side_effect = OSError('unavailable')

        if result == 'failed':
            with pytest.raises(OSError, match='unavailable'):
                await database.register_url(model)
        else:
            assert await database.register_url(model) is True

        labels = {'service': 'MongoDatabase', 'operation': 'register_url'}
        assert metrics.registry.get_sample_value('linksurf_storage_writes_total', {
            **labels, 'outcome': 'error' if result == 'failed' else 'success',
        }) == 1
        assert metrics.registry.get_sample_value('linksurf_storage_writes_duration_seconds_count', labels) == 1

    @pytest.mark.parametrize('document,expected_count', [(None, 0), ({'count': 3, 'oldest': '2026-12-12T12:00:00+00:00'}, 3)])
    async def test_pending_snapshot_keeps_timezone_and_empty_state(self, document, expected_count):
        database = MongoDatabase('mongodb://unused')
        database._database = MagicMock()
        cursor = AsyncMock()
        cursor.to_list.return_value = [document] if document else []
        database._database.__getitem__.return_value.aggregate = AsyncMock(return_value=cursor)

        result = await database.get_pending_work_stats()

        assert result.count == expected_count
        assert result.oldest_started_at == (datetime(2026, 12, 12, 12, tzinfo=timezone.utc) if document else None)

    async def test_recrawl_preserves_sitemap_resource_without_reusing_blob(self):
        database = MongoDatabase("mongodb://unused")
        collection = AsyncMock()
        database._database = MagicMock()
        database._database.__getitem__.return_value = collection
        collection.find_one.return_value = {
            "address": "https://storage.example.com/index",
            "crawls": [{
                "id": "old",
                "resource": "sitemap",
                "content": {"key": "old-blob", "type": "text/xml"},
                "metadata": {"language": "stale"},
            }],
        }

        await database.start_crawl("hash", Crawl(id="next"))

        update = collection.update_one.await_args.args[1]
        pending = update["$set"]["pending"]

        assert pending["resource"] == "sitemap"
        assert pending["content"] is None
        assert pending["metadata"] == {}
        assert update["$push"]["crawls"]["$each"][0]["resource"] == "sitemap"
