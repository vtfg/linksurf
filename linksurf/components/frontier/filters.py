import asyncio
from urllib.robotparser import RobotFileParser

from linksurf.common.constants import REDIRECT_LOOP_STATUS_CODE
from linksurf.common.models import Country, HTTPRequest, HTTPRequestMetadata, MimeType, URL
from linksurf.common.payload import Payload
from linksurf.common.settings import Settings
from linksurf.common.types import Error
from linksurf.components.base import Decision, Filter, FilterResponse
from linksurf.services import Cache, Fetcher, Lock, Services
from linksurf.services.cache import ONE_DAY_IN_SECONDS, RobotsRecord
from linksurf.services.fetcher import MaxRedirectsError
from linksurf.utils.dns import check_domain_availability
from linksurf.utils.env import get_env
from linksurf.utils.geoip import IPInfoClient
from linksurf.utils.http import content_type_from_header


async def _reachable_ip(url: URL, cache: Cache, proxy: str | None) -> tuple[str | None, Error | None]:
    try:
        cached = await cache.get_domain_status(url.domain, url.port)
    except Exception as e:
        return None, Error("Cache lookup failed.", retriable=True, exception=e)

    if cached is not None:
        available, ip = cached
    else:
        available, ip = await asyncio.to_thread(check_domain_availability, url.domain, url.port, proxy=proxy)

        try:
            await cache.save_domain_status(url.domain, url.port, available, ip)
        except Exception as e:
            return None, Error("Cache write failed.", retriable=True, exception=e)

    if not available or ip is None:
        return None, Error("URL is invalid or unreachable.", retriable=True, delay_seconds=ONE_DAY_IN_SECONDS)

    return ip, None


class DNSFilter(Filter):
    """
    Checks domain reachability and records the resolved IP address.
    """

    async def on_start(self, settings: Settings, services: Services):
        self.proxy = settings.proxy
        self.cache = services.cache

    async def execute(self, payload: Payload) -> FilterResponse:
        ip, error = await _reachable_ip(payload.url, self.cache, self.proxy)

        if error is not None:
            return FilterResponse(error=error)

        return FilterResponse(decision=Decision.ALLOW, metadata={"dns": {"available": True, "ip": ip}})


class CountryFilter(Filter):
    """
    Checks the domain's country using its TLD or the cached IP geolocation.
    """

    def __init__(self, allowed: list[Country]):
        self.allowed = allowed

    async def on_start(self, settings: Settings, services: Services):
        self.cache = services.cache
        self.proxy = settings.proxy
        self.ipinfo = IPInfoClient(services.fetcher, get_env("IPINFO_TOKEN"))

    async def execute(self, payload: Payload) -> FilterResponse:
        code, error = await self._country_code(payload)

        if error is not None:
            return FilterResponse(error=error)

        decision = Decision.ALLOW if code in self.allowed else Decision.REJECT
        return FilterResponse(decision=decision, metadata={"country": code})

    async def _country_code(self, payload: Payload) -> tuple[str | None, Error | None]:
        url = payload.url

        if url.domain.endswith(".br"):
            return Country.BRAZIL.value, None

        try:
            found, code = await self.cache.get_domain_country(url.domain, url.port)
        except Exception as e:
            return None, Error("Cache lookup failed.", retriable=True, exception=e)

        if found:
            return code, None

        ip, error = await _reachable_ip(url, self.cache, self.proxy)

        if error is not None:
            return None, error

        try:
            code = await self.ipinfo.lookup(ip, payload.correlation_id, "Frontier")
        except Exception as e:
            return None, Error("GeoIP lookup failed.", retriable=True, exception=e)

        try:
            await self.cache.save_domain_country(url.domain, url.port, code)
        except Exception as e:
            return None, Error("Cache write failed.", retriable=True, exception=e)

        return code, None


class RobotsExclusionFilter(Filter):
    """
    Queries the website's robots.txt file and ensures page can be accessed.

    Follows (almost) all instructions described in [RFC 9309](https://datatracker.ietf.org/doc/html/rfc9309).

    The raw robots.txt result (status code, content type, body) is always cached, regardless of
    outcome, so that a domain we already know to be unreachable, forbidden, or erroring doesn't get
    re-fetched for every URL. Cached and freshly-fetched records go through the same validation logic.
    """

    identifier: str

    cache: Cache
    fetcher: Fetcher
    lock: Lock

    async def on_start(self, settings: Settings, services: Services):
        self.identifier = settings.identifier

        self.cache = services.cache
        self.fetcher = services.fetcher
        self.lock = services.lock

    async def execute(self, payload: Payload) -> FilterResponse:
        origin = payload.url.origin

        try:
            record = await self.cache.get_domain_robots_txt(origin)
        except Exception as e:
            return FilterResponse(error=Error("Cache lookup failed.", retriable=True, exception=e))

        if record is not None:
            return self._evaluate(payload.url, record, cached=True)

        try:
            async with self.lock.acquire(f"robots:{origin}", ttl_seconds=60, blocking_timeout_seconds=45):
                # Another worker may have populated the cache while we waited.
                record = await self.cache.get_domain_robots_txt(origin)
                cached = record is not None

                if record is None:
                    record, error = await self._fetch_and_cache(payload)

                    if error is not None:
                        return FilterResponse(error=error)
        except Exception as e:
            return FilterResponse(error=Error("Robots cache refresh failed.", retriable=True, exception=e))

        return self._evaluate(payload.url, record, cached=cached)

    async def _fetch_and_cache(self, payload: Payload) -> tuple[RobotsRecord | None, Error | None]:
        origin = payload.url.origin
        request = HTTPRequest(
            url=f"{origin}/robots.txt", follow_redirects=True,
            metadata=HTTPRequestMetadata(
                correlation_id=payload.correlation_id, component="Frontier", resource="robots",
            ),
        )

        try:
            # Bound the entire redirect chain to less than the Redis lock lease.
            response = await asyncio.wait_for(self.fetcher.http(request), timeout=request.timeout)
        except MaxRedirectsError:
            record = RobotsRecord(status_code=REDIRECT_LOOP_STATUS_CODE, content_type=None, text="")
        except Exception as e:
            return None, Error("HTTP fetch failed.", retriable=True, exception=e)
        else:
            text = response.text if response.status_code == 200 else ""
            record = RobotsRecord(response.status_code, response.content_type, text)

        try:
            await self.cache.save_domain_robots_txt(origin, record)
        except Exception as e:
            return None, Error("Cache write failed.", retriable=True, exception=e)

        return record, None

    def _evaluate(self, url: URL, record: RobotsRecord, *, cached: bool) -> FilterResponse:
        status = record.status_code

        if status in (403, 429):
            reason = "access denied" if status == 403 else "rate limited"
            return FilterResponse(error=Error(
                f"Robots Exclusion Protocol {reason}.", retriable=True, delay_seconds=ONE_DAY_IN_SECONDS,
            ))

        available = status == 200 and content_type_from_header(record.content_type) == MimeType.TEXT
        delay = None
        declared = None

        if available:
            parser = RobotFileParser()
            parser.parse(record.text.splitlines())
            can_fetch = parser.can_fetch(self.identifier, url.address)
            delay = parser.crawl_delay(self.identifier)
            declared = parser.site_maps()
        else:
            can_fetch = status in (200, REDIRECT_LOOP_STATUS_CODE) or 400 <= status < 500

        metadata = {
            "robots": {"available": available, "can_fetch": can_fetch, "delay": delay, "cache_hit": cached},
        }

        # Declarations apply to the origin even when this particular URL is denied.
        if not cached and (available or can_fetch):
            metadata["sitemaps"] = declared or [f"{url.origin}/sitemap.xml"]

        decision = Decision.ALLOW if can_fetch else Decision.REJECT
        return FilterResponse(decision=decision, metadata=metadata)


class URLExtensionFilter(Filter):
    def __init__(self, allowed: list[str]):
        self.allowed = allowed

    async def execute(self, payload: Payload) -> FilterResponse:
        extension = payload.url.extension

        if extension not in self.allowed:
            return FilterResponse(decision=Decision.REJECT)

        return FilterResponse(decision=Decision.ALLOW)
