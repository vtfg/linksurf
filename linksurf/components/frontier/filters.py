import asyncio
from urllib.robotparser import RobotFileParser

from linksurf.common.models import Country, HTTPRequest, HTTPRequestMetadata, MimeType, URL
from linksurf.common.payload import Payload
from linksurf.common.settings import Settings
from linksurf.common.types import Error
from linksurf.components.base import Decision, Filter, FilterResponse
from linksurf.services import Cache, Fetcher, Services
from linksurf.services.cache import ONE_DAY_IN_SECONDS, RobotsRecord
from linksurf.services.fetcher import MaxRedirectsError
from linksurf.utils.dns import check_domain_availability
from linksurf.utils.env import get_env
from linksurf.utils.geoip import IPInfoClient

# sentinel status code used when robots.txt couldn't be fetched due to a redirect loop
REDIRECT_LOOP_STATUS_CODE = 0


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

    async def on_start(self, settings: Settings, services: Services):
        self.identifier = settings.identifier

        self.cache = services.cache
        self.fetcher = services.fetcher

    async def execute(self, payload: Payload) -> FilterResponse:
        try:
            record = await self.cache.get_domain_robots_txt(payload.url.domain, payload.url.port)
        except Exception as e:
            return FilterResponse(error=Error("Cache lookup failed.", retriable=True, exception=e))

        cached = record is not None

        if record is None:
            record, error = await self._fetch(payload)

            if error is not None:
                return FilterResponse(error=error)

            try:
                await self.cache.save_domain_robots_txt(payload.url.domain, payload.url.port, record.status_code,
                                                        record.content_type,
                                                        record.text)
            except Exception as e:
                return FilterResponse(error=Error("Cache write failed.", retriable=True, exception=e))

        available, can_fetch, delay, error = self._validate(record, payload.url.address)

        if error is not None:
            return FilterResponse(error=error)

        decision = Decision.ALLOW if can_fetch else Decision.REJECT
        return FilterResponse(decision=decision, metadata={
            "robots": {"available": available, "can_fetch": can_fetch, "delay": delay, "cache_hit": cached},
        })

    async def _fetch(self, payload: Payload) -> tuple[RobotsRecord | None, Error | None]:
        robots_url = f"{payload.url.origin}/robots.txt"

        request = HTTPRequest(url=robots_url, follow_redirects=True,
                              metadata=HTTPRequestMetadata(correlation_id=payload.correlation_id, component="Frontier"))

        try:
            response = await self.fetcher.http(request)
        except MaxRedirectsError:
            return RobotsRecord(status_code=REDIRECT_LOOP_STATUS_CODE, content_type=None, text=""), None
        except Exception as e:
            return None, Error("HTTP fetch failed.", retriable=True, exception=e)

        text = response.text if response.status_code == 200 else ""

        return RobotsRecord(status_code=response.status_code, content_type=response.content_type, text=text), None

    def _validate(self, record: RobotsRecord, url: str) -> tuple[bool, bool, float | None, Error | None]:
        """
        Validates a robots.txt record (cached or freshly fetched) and returns (available, can_fetch, delay, error).
        """

        if record.status_code == 403:
            return False, False, None, Error("Robots Exclusion Protocol access denied.", retriable=True,
                                             delay_seconds=ONE_DAY_IN_SECONDS)

        if record.status_code == 429:
            return False, False, None, Error("Robots Exclusion Protocol rate limited.", retriable=True,
                                             delay_seconds=ONE_DAY_IN_SECONDS)

        if record.status_code == REDIRECT_LOOP_STATUS_CODE:
            return False, True, None, None

        if 400 <= record.status_code < 500:
            return False, True, None, None

        if 500 <= record.status_code < 600:
            return False, False, None, None

        if record.status_code == 200:
            content_type = record.content_type.split(";")[0].strip() if record.content_type else None

            if content_type != MimeType.TEXT:
                return False, True, None, None

            parser = self._build_parser(record.text)

            can_fetch = parser.can_fetch(self.identifier, url)
            delay = parser.crawl_delay(self.identifier)

            return True, can_fetch, delay, None

        # unexpected status code: block requests until the cache entry expires
        return False, False, None, None

    def _build_parser(self, contents: str) -> RobotFileParser:
        parser = RobotFileParser()

        parser.parse(contents.splitlines())

        return parser


class URLExtensionFilter(Filter):
    def __init__(self, allowed: list[str]):
        self.allowed = allowed

    async def execute(self, payload: Payload) -> FilterResponse:
        extension = payload.url.extension

        if extension not in self.allowed:
            return FilterResponse(decision=Decision.REJECT)

        return FilterResponse(decision=Decision.ALLOW)
