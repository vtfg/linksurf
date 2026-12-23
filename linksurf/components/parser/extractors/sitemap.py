from dataclasses import dataclass
from gzip import GzipFile
from io import BytesIO
from xml.etree.ElementTree import TreeBuilder, XMLParser, fromstring

from linksurf.common.constants import FIFTY_MEGABYTES_IN_BYTES
from linksurf.common.models import SITEMAP_MIME_TYPES
from linksurf.common.payload import Payload
from linksurf.components.parser.extractors import Extractor, ExtractorRules

SITEMAP_NAMESPACE = "{http://www.sitemaps.org/schemas/sitemap/0.9}"


@dataclass
class Sitemap:
    is_index: bool
    locations: list[str]

    @property
    def summary(self) -> dict[str, int | bool]:
        return {"is_index": self.is_index, "entries": len(self.locations)}


class SitemapBuilder(TreeBuilder):
    def doctype(self, name, pubid, system):
        raise ValueError("Sitemap must not contain a document type declaration.")


class SitemapExtractor(Extractor):
    NAME = "sitemap"
    RULES = ExtractorRules(mime_types=list(SITEMAP_MIME_TYPES))

    def extract(self, payload: Payload, contents: bytes, /) -> Sitemap:
        # HTTP content encoding may already have been decoded by the fetcher.
        if contents.startswith(b"\x1f\x8b"):
            with GzipFile(fileobj=BytesIO(contents)) as stream:
                contents = stream.read(FIFTY_MEGABYTES_IN_BYTES + 1)

        if len(contents) > FIFTY_MEGABYTES_IN_BYTES:
            raise ValueError("Uncompressed sitemap size limit exceeded.")

        # XML can also be served as text/plain. Recognize only lists of absolute URLs.
        prefix = contents.removeprefix(b"\xef\xbb\xbf").lstrip()[:8].lower()

        if prefix.startswith((b"http://", b"https://")):
            locations = []

            for line in contents.decode("utf-8-sig").splitlines():
                location = line.strip()

                if not location:
                    continue

                if not location.lower().startswith(("http://", "https://")) or len(location.split()) != 1:
                    raise ValueError("Invalid plain-text sitemap.")

                locations.append(location)

            return Sitemap(is_index=False, locations=locations)

        root = fromstring(contents, parser=XMLParser(target=SitemapBuilder()))
        namespace = SITEMAP_NAMESPACE if root.tag.startswith(SITEMAP_NAMESPACE) else ""
        name = root.tag.removeprefix(namespace)

        if name not in ("urlset", "sitemapindex"):
            raise ValueError("Invalid sitemap root.")

        # Only direct locations count. Extensions such as image:loc aren't page links.
        is_index = name == "sitemapindex"
        entry = "sitemap" if is_index else "url"
        locations = root.iterfind(f"{namespace}{entry}/{namespace}loc")

        return Sitemap(is_index=is_index, locations=[loc.text for loc in locations if loc.text])
