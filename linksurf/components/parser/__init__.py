import asyncio
import re
from collections.abc import Iterable
from itertools import batched

from linksurf.broker.base import Broker
from linksurf.common.models import Language, Link, ResourceType
from linksurf.common.payload import Payload
from linksurf.common.settings import Settings
from linksurf.common.types import Error
from linksurf.components.base import ConsumerComponent
from linksurf.components.parser.extractors import ExtractorsRegistry
from linksurf.components.parser.extractors.html import (
    AuthorExtractor,
    LinksExtractor,
    MetadataExtractor,
    TextExtractor,
)
from linksurf.components.parser.extractors.sitemap import Sitemap, SitemapExtractor
from linksurf.components.parser.filters import LanguageFilter
from linksurf.logger import Logger
from linksurf.observability import metrics
from linksurf.services import Services, BlobStorage, Cache
from linksurf.utils.url import deduplicate_urls


class Parser(ConsumerComponent):
    NAME = "Parser"
    CONCURRENCY = {
        ResourceType.PAGE: 10,
        ResourceType.SITEMAP: 1,
    }

    blob_storage: BlobStorage
    cache: Cache

    def __init__(self, broker: Broker):
        super().__init__(broker)

        self.filters = [
            LanguageFilter(allowed=[Language.PORTUGUESE]),
        ]

        self.extractors_registry = ExtractorsRegistry()
        self.extractors_registry.register(MetadataExtractor())
        self.extractors_registry.register(LinksExtractor(), callback=self._publish_links)
        self.extractors_registry.register(AuthorExtractor())
        self.extractors_registry.register(TextExtractor())
        self.extractors_registry.register(SitemapExtractor(), callback=self._publish_sitemap)

    async def on_start(self, settings: Settings, services: Services):
        await super().on_start(settings, services)

        self.blob_storage = services.blob_storage
        self.cache = services.cache

        for resource, concurrency in self.CONCURRENCY.items():
            await self.subscribe(f"url.parse.{resource.value}", self.parse, concurrency=concurrency)

    async def parse(self, payload: Payload) -> Error | None:
        if payload.content is None:
            return Error("Payload has no content.", retriable=False)

        try:
            contents = await self.blob_storage.download(payload.content.key)
        except Exception as e:
            return Error("Blob download failed.", retriable=True, exception=e)

        results = await asyncio.to_thread(self.extractors_registry.extract, payload, contents)

        if not results:
            return Error("No matching extractors for content.", retriable=False)

        extracted = {}
        resource = ResourceType.PAGE

        for result in results:
            extractor = result.entry.extractor

            if result.exception is not None:
                if isinstance(extractor, SitemapExtractor):
                    # Plain text and binary responses can also match the sitemap MIME types.
                    if payload.is_sitemap:
                        return Error("Invalid sitemap.", retriable=False, exception=result.exception)

                    return None

                Logger().warning(
                    "component.warning",
                    message=f"Extractor {extractor.NAME} failed for {payload.url.address}",
                    exception=str(result.exception),
                )

                continue

            data = result.data

            if result.entry.callback:
                await result.entry.callback(payload, data)

            if isinstance(extractor, LinksExtractor):
                extracted["link_count"] = len(data)
                continue

            if isinstance(data, Sitemap):
                resource = ResourceType.SITEMAP
                data = data.summary

            extracted[extractor.NAME] = data

        payload.resource = resource
        payload.content.extracted = extracted

        if extracted:
            metrics.pipeline.labels("parsed").inc()

        if not payload.is_sitemap:
            proceed, error = await self._filter_page(payload)

            if error is not None or not proceed:
                return error

        payload.published = True

        await self.publish("url.store", payload)

        return None

    async def _filter_page(self, payload: Payload) -> tuple[bool | None, Error | None]:
        proceed, error = await self.filter(payload)

        language = payload.get_metadata("language")

        if not isinstance(language, str) or not re.fullmatch("[a-z]{2}", language):
            language = "unknown"

        metrics.content_languages.labels(language).inc()

        # currently the extracted text is only used for language filtering
        # no point in saving to the database
        payload.content.extracted.pop("text", None)

        return proceed, error

    async def _publish_links(self, payload: Payload, links: list[Link]):
        metrics.content_links.labels(ResourceType.PAGE.value).observe(len(links))

        await self._publish_urls(payload, (link.target for link in links), ResourceType.PAGE)

    async def _publish_sitemap(self, payload: Payload, sitemap: Sitemap):
        metrics.content_links.labels(ResourceType.SITEMAP.value).observe(len(sitemap.locations))

        resource = ResourceType.SITEMAP if sitemap.is_index else ResourceType.PAGE

        await self._publish_urls(payload, sitemap.locations, resource)

    async def _publish_urls(
            self,
            payload: Payload,
            locations: Iterable[str],
            resource: ResourceType,
    ) -> None:
        urls = deduplicate_urls(locations, exclude=payload.url.address)

        for batch in batched(urls, 500):
            try:
                seen_results = await self.cache.are_urls_seen(list(batch))
            except Exception as e:
                Logger().warning(
                    "component.warning",
                    message="Failed to check if URLs are seen.",
                    exception=str(e),
                )

                # The Frontier still deduplicates every URL.
                seen_results = [False] * len(batch)

            unseen = tuple(
                Payload(url, resource=resource)
                for url, seen in zip(batch, seen_results)
                if not seen
            )

            if unseen:
                await self.publish("url.process", *unseen)
