from unittest.mock import AsyncMock, MagicMock

from linksurf.common.models import URL
from linksurf.services.cache import RedisCache


class TestRedisCache:
    async def test_records_seen_check_latency_by_command(self, metrics):
        cache = RedisCache("localhost", 6379)
        cache._client = MagicMock(
            sismember=AsyncMock(return_value=1),
            smismember=AsyncMock(return_value=[1, 0]),
        )
        seen = URL("https://example.com/seen")
        unseen = URL("https://example.com/unseen")

        assert await cache.is_url_seen(seen)
        assert await cache.are_urls_seen([seen, unseen]) == [True, False]
        assert await cache.are_urls_seen([]) == []

        metric = "linksurf_redis_seen_check_duration_seconds_count"
        assert metrics.registry.get_sample_value(metric, {"command": "SISMEMBER"}) == 1
        assert metrics.registry.get_sample_value(metric, {"command": "SMISMEMBER"}) == 1
