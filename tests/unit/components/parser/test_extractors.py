import gzip

import pytest

from linksurf.common.models import URL
from linksurf.common.payload import Payload
from linksurf.components.parser.extractors.sitemap import SitemapExtractor


class TestSitemapExtractor:
    def test_uncompressed_size_is_bounded(self, monkeypatch):
        monkeypatch.setattr("linksurf.components.parser.extractors.sitemap.FIFTY_MEGABYTES_IN_BYTES", 32)

        body = gzip.compress(b"<urlset>" + b" " * 100 + b"</urlset>")

        with pytest.raises(ValueError, match="size limit"):
            SitemapExtractor().extract(Payload(URL("https://example.com/map")), body)
