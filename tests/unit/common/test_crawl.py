import json
from dataclasses import asdict
from datetime import datetime, timezone

import pytest

from linksurf.common.models import ComponentExecution, Crawl, ResourceType, URL
from linksurf.common.payload import Payload


class TestCrawl:
    def test_crawl_history_rejects_unknown_execution_fields(self):
        execution = ComponentExecution('Parser', [], None, [])
        document = {
            'id': 'crawl', 'started_at': datetime.now(timezone.utc), 'finished_at': None,
            'components': [{**asdict(execution), 'obsolete_metadata': 'old value'}],
        }

        with pytest.raises(TypeError, match='obsolete_metadata'):
            Crawl.from_dict(document)

    def test_resource_round_trips_before_download(self):
        payload = Payload(URL("https://example.com/feed"), resource=ResourceType.SITEMAP)
        data = json.loads(json.dumps(payload.to_dict()))

        assert data["content"] is None
        assert Payload.from_dict(data).resource is ResourceType.SITEMAP

        document = asdict(Crawl(resource=ResourceType.SITEMAP))

        assert Crawl.from_dict(document).resource is ResourceType.SITEMAP

        del data["resource"]
        del document["resource"]

        assert Payload.from_dict(data).resource is ResourceType.PAGE
        assert Crawl.from_dict(document).resource is ResourceType.PAGE
