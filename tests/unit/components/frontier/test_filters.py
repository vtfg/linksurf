import pytest

from linksurf.common.models import Country, HTTPRequest, HTTPResponse, URL
from linksurf.common.payload import Payload
from linksurf.components.base import Decision
from linksurf.components.frontier.filters import CountryFilter, DNSFilter, URLExtensionFilter


class TestCountryFilter:
    @pytest.fixture(autouse=True)
    def configure_ipinfo(self, monkeypatch):
        monkeypatch.setenv("IPINFO_TOKEN", "test-token")

    @pytest.mark.parametrize("code, decision", [
        ("BR", Decision.ALLOW), ("US", Decision.REJECT), ("ZZ", Decision.REJECT), (None, Decision.REJECT),
    ])
    async def test_uses_cached_country(self, code, decision, settings, services):
        services.cache.mock("get_domain_country", (True, code))
        executor = CountryFilter(allowed=[Country.BRAZIL])
        await executor.on_start(settings, services)

        response = await executor.execute(Payload(URL("https://example.com/"), metadata={"country": "US"}))

        assert response.error is None
        assert response.decision is decision
        assert response.metadata == {"country": code}

    async def test_uses_brazilian_tld(self, settings, services):
        executor = CountryFilter(allowed=[Country.BRAZIL])
        await executor.on_start(settings, services)

        response = await executor.execute(Payload(URL("https://example.com.br/")))

        assert response.decision is Decision.ALLOW
        assert response.metadata == {"country": "BR"}

    async def test_resolves_ip_without_dns_filter(self, settings, services, monkeypatch):
        ip = "192.0.2.1"
        monkeypatch.setattr("linksurf.components.frontier.filters.check_domain_availability",
                            lambda domain, port, *, proxy: (True, ip))
        services.cache.mock("get_domain_country", (False, None))
        services.cache.mock("get_domain_status", None)
        services.cache.mock("save_domain_status", None)
        services.cache.mock("save_domain_country", None)

        def lookup(request: HTTPRequest):
            assert f"/lite/{ip}/country_code" in request.url
            return HTTPResponse(request.url, 200, {}, b"BR", "utf-8", 0, [], request)

        services.fetcher.mock("http", lookup)
        executor = CountryFilter(allowed=[Country.BRAZIL])
        await executor.on_start(settings, services)

        response = await executor.execute(Payload(URL("https://example.com/")))

        assert response.error is None
        assert response.decision is Decision.ALLOW
        assert response.metadata == {"country": "BR"}


async def test_dns_filter_reports_resolved_ip(settings, services):
    services.cache.mock("get_domain_status", (True, "192.0.2.1"))
    executor = DNSFilter()
    await executor.on_start(settings, services)

    response = await executor.execute(Payload(URL("https://example.com/")))

    assert response.decision is Decision.ALLOW
    assert response.metadata == {"dns": {"available": True, "ip": "192.0.2.1"}}


@pytest.mark.parametrize("path, decision", [
    ("/index.HTML", Decision.ALLOW), ("/index.htm", Decision.ALLOW),
    ("/index.php", Decision.REJECT), ("/", Decision.REJECT),
])
async def test_extension_filter_reads_url_path(path, decision):
    executor = URLExtensionFilter(allowed=["html", "htm"])
    payload = Payload(URL(f"https://example.com{path}"), metadata={"extension": "php"})

    response = await executor.execute(payload)

    assert response.error is None
    assert response.decision is decision
