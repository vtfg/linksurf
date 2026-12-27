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

    @pytest.mark.parametrize("compressed", [False, True])
    def test_plain_text_sitemap(self, compressed):
        body = b"\xef\xbb\xbfhttps://example.com/one\r\n\r\nhttps://other.com/two?q=a&b=c\n"
        payload = Payload(URL("https://example.com/sitemap.txt"))
        result = SitemapExtractor().extract(payload, gzip.compress(body) if compressed else body)

        assert not result.is_index
        assert result.locations == ["https://example.com/one", "https://other.com/two?q=a&b=c"]

    def test_mixed_text_is_not_a_sitemap(self):
        with pytest.raises(ValueError):
            SitemapExtractor().extract(Payload(URL("https://example.com/")), b"https://example.com/\nSome prose")
