from dataclasses import asdict
from datetime import datetime, timezone

from linksurf.common.models import ComponentExecution, Crawl


def test_crawl_history_ignores_obsolete_execution_fields():
    execution = ComponentExecution('Parser', [], None, [], [])
    document = {
        'id': 'crawl', 'started_at': datetime.now(timezone.utc), 'finished_at': None,
        'components': [{**asdict(execution), 'obsolete_metadata': 'old value'}],
    }

    assert Crawl.from_dict(document).components == [execution]
