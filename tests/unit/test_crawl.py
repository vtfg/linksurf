from dataclasses import asdict
from datetime import datetime, timezone

import pytest

from linksurf.common.models import ComponentExecution, Crawl


def test_crawl_history_rejects_unknown_execution_fields():
    execution = ComponentExecution('Parser', [], None, [], [])
    document = {
        'id': 'crawl', 'started_at': datetime.now(timezone.utc), 'finished_at': None,
        'components': [{**asdict(execution), 'obsolete_metadata': 'old value'}],
    }

    with pytest.raises(TypeError, match='obsolete_metadata'):
        Crawl.from_dict(document)
