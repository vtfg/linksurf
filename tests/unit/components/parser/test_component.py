import pytest

from linksurf.common.models import URL, Content, MimeType, HTTPResponseSummary
from linksurf.common.payload import Payload
from linksurf.components.parser import Parser
from tests.fakes.broker import FakeBroker


class TestParser:
    @pytest.mark.parametrize('language,expected', [('pt', 'pt'), ('en', 'en'), ('user-controlled-label', 'unknown')])
    async def test_measures_language_and_links_before_filtering(self, metrics, services, settings, listener,
                                                              language, expected):
        broker = FakeBroker()
        parser = Parser(broker)
        payload = Payload(URL('https://example.com/'), crawl_id='crawl', content=Content('key', MimeType.HTML))
        html = (f'<html lang="{language}"><head><title>Page</title></head><body>'
                '<a href="/next">First</a><a href="/next">Second</a></body></html>').encode()
        payload.response = HTTPResponseSummary(200, {'Content-Type': 'text/html'}, 'utf-8', 1, len(html), [])
        services.blob_storage.mock('download', html)
        services.cache.mock('are_urls_seen', lambda urls: [False] * len(urls))
        services.database.mock('record_language', None)
        await parser.on_start(settings, services)

        error = await parser.parse(payload)

        assert error is None
        assert metrics.registry.get_sample_value('linksurf_pipeline_urls_total', {'stage': 'parsed'}) == 1
        assert metrics.registry.get_sample_value('linksurf_content_languages_total', {'language': expected}) == 1
        assert metrics.registry.get_sample_value('linksurf_content_links_count') == 1
        assert metrics.registry.get_sample_value('linksurf_content_links_sum') == 2
        assert len(broker.messages['url.process']) == 1
        assert payload.published is (language == 'pt')
