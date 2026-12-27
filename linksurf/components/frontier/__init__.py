from importlib.resources import files
from uuid import uuid4

from linksurf.broker.base import Broker
from linksurf.common.models import Country, Crawl, ResourceType, URL
from linksurf.common.payload import Payload
from linksurf.common.settings import Settings
from linksurf.common.types import Error
from linksurf.components.base import ConsumerComponent
from linksurf.components.frontier.deduplicators import URLDeduplicator
from linksurf.components.frontier.filters import (
    CountryFilter,
    DNSFilter,
    RobotsExclusionFilter,
)
from linksurf.components.frontier.prioritizers import MultiFactorPrioritizer
from linksurf.components.frontier.rules import (
    BLOCKED_EXTENSIONS,
    BlockedDomainsRule,
    SchemeRule,
    URLExtensionRule,
    URLLimitsRule,
)
from linksurf.events import CrawlPendingEvent
from linksurf.events.bus import EventBus
from linksurf.observability import Outcome, current_observation, metrics
from linksurf.services import Database, Services
from linksurf.services.database import URLModel
from linksurf.utils.hashing import bucketize
from linksurf.utils.url import deduplicate_urls


class Frontier(ConsumerComponent):
    NAME = "Frontier"
    TOPIC = "url.process"

    database: Database

    def __init__(self, broker: Broker):
        super().__init__(broker)

        domain_list = files("linksurf.resources").joinpath("blocked_domains.txt")
        blocked_domains = domain_list.read_text(encoding="utf-8").split()

        self.rules = [
            SchemeRule(allowed=["http", "https"]),
            URLExtensionRule(blocked=BLOCKED_EXTENSIONS),
            URLLimitsRule(max_length=2048, max_path_depth=10),
            BlockedDomainsRule(blocked=blocked_domains),
        ]
        self.deduplicator = URLDeduplicator()
        self.filters = [
            DNSFilter(),
            CountryFilter(allowed=[Country.BRAZIL]),
            RobotsExclusionFilter(),
        ]
        self.prioritizer = MultiFactorPrioritizer()

    async def on_start(self, settings: Settings, services: Services) -> None:
        await super().on_start(settings, services)

        self.database = services.database

        await self.subscribe(self.TOPIC, self.process, concurrency=100)

    async def process(self, payload: Payload) -> Error | None:
        metrics.pipeline.labels("discovered").inc()

        payload.crawl_id = payload.crawl_id or uuid4().hex

        # classify ordinary links before extension filtering and download scheduling.
        filename = payload.url.path.rsplit("/", 1)[-1].lower()

        named_sitemap = "sitemap" in filename and filename.endswith((".xml", ".txt", ".txt.gz"))

        if named_sitemap or filename.endswith(".xml.gz"):
            payload.resource = ResourceType.SITEMAP

        proceed, error = await self.rule(payload)

        if error is not None:
            return error

        if not proceed:
            return None

        seen, error = await self.deduplicate(payload)

        if error is not None:
            return error

        if seen:
            return None

        proceed, error = await self.filter(payload)

        if error is not None:
            return error

        # robots declarations apply to the origin even when this path is denied
        sitemaps = payload.metadata.pop("sitemaps", [])

        if sitemaps:
            await self._publish_sitemaps(payload, sitemaps)

        if not proceed:
            return None

        priority, error = await self.prioritize(payload)

        if error is not None:
            return error

        payload.priority = priority

        bucket = bucketize(payload.url.domain)

        observation = current_observation()
        execution = self.create_execution(payload, payload.execution_started_at, observation)
        crawl = Crawl(
            id=payload.crawl_id,
            components=[execution],
            resource=payload.resource,
            started_at=payload.execution_started_at,
        )
        payload.crawl_started_at = crawl.started_at
        url = URLModel(
            address=payload.url.address,
            hash=payload.url.hash,
            domain=payload.url.domain,
            bucket=bucket,
            priority=payload.priority or 0,
            correlation_id=payload.correlation_id,
            discovered_at=payload.discovered_at,
            crawls=[crawl],
            pending=payload.to_dict(),
        )

        try:
            await self.database.save_domain(payload.url.domain, bucket)

            admitted = await self.database.register_url(url)

            if admitted is False:
                observation.set_outcome(Outcome.DUPLICATE)

                return None

            payload.admitted = True
            metrics.pipeline.labels("admitted").inc()
        except Exception as e:
            return Error("Database write failed.", retriable=True, exception=e)

        await EventBus().emit(
            CrawlPendingEvent(correlation_id=payload.correlation_id, component=self.NAME, url=url.address)
        )

        return None

    async def _publish_sitemaps(self, source: Payload, locations: list[str]) -> None:
        urls = [
            url for url in deduplicate_urls(locations)
            if url.scheme in ("http", "https") and not any(c.isspace() for c in url.address)
        ]

        if not urls:
            urls = [URL(f"{source.url.origin}/sitemap.xml")]

        targets = []

        for url in urls:
            if url.address == source.url.address:
                source.resource = ResourceType.SITEMAP
            else:
                targets.append(Payload(url, resource=ResourceType.SITEMAP))

        if targets:
            await self.publish(self.TOPIC, *targets)
