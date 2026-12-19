from linksurf.common.constants import TEN_MEGABYTES_IN_BYTES
from linksurf.common.models import MimeType
from linksurf.common.payload import Payload
from linksurf.common.types import Error
from linksurf.components.base import Decision, Filter, FilterResponse


class ContentTypeHeaderFilter(Filter):
    """
    Reads the URL's content type from the response headers.
    """

    async def execute(self, payload: Payload) -> FilterResponse:
        raw = payload.response.headers.get("Content-Type")
        mime_type = raw.split(";")[0].strip() if raw else None

        if mime_type is None:
            return FilterResponse(error=Error("Unknown content type.", retriable=False))

        return FilterResponse(decision=Decision.ALLOW, metadata={"content_type": mime_type})


class ContentLengthHeaderFilter(Filter):
    """
    Reads and parses the URL's content length from the response headers as bytes.
    """

    async def execute(self, payload: Payload) -> FilterResponse:
        raw_length = payload.response.headers.get("Content-Length")

        chunked = "chunked" in payload.response.headers.get("Transfer-Encoding", "").lower()

        if chunked:
            return FilterResponse(
                decision=Decision.ALLOW, metadata={"content_length": {"value": None, "chunked": True}},
            )

        if raw_length is None:
            return FilterResponse(
                decision=Decision.ALLOW, metadata={"content_length": {"value": None, "chunked": False}},
            )

        try:
            length = self._parse_length(raw_length)
        except Exception as e:
            return FilterResponse(error=Error("Invalid content length.", retriable=False, exception=e))

        return FilterResponse(
            decision=Decision.ALLOW, metadata={"content_length": {"value": length, "chunked": False}},
        )

    def _parse_length(self, raw: str) -> int:
        if "," in raw:
            parts = [p.strip() for p in raw.split(",")]

            if len(set(parts)) > 1:
                raise ValueError("Conflicting Content-Length headers")

            value = parts[0]
        else:
            value = raw

        try:
            size = int(value)
        except ValueError:
            raise ValueError(f"Invalid Content-Length format: {value!r}")

        if size < 0:
            raise ValueError("Negative Content-Length")

        return size


class ContentTypeFilter(Filter):
    def __init__(self, allowed: list[MimeType]):
        self.allowed = allowed

    async def execute(self, payload: Payload) -> FilterResponse:
        type = payload.get_metadata("content_type")

        if type not in self.allowed:
            return FilterResponse(decision=Decision.REJECT)

        return FilterResponse(decision=Decision.ALLOW)


class ContentLengthFilter(Filter):
    def __init__(self, max_bytes: int = TEN_MEGABYTES_IN_BYTES):
        if max_bytes > TEN_MEGABYTES_IN_BYTES:
            raise ValueError(f"Defined maximum content length is higher than allowed (10MB).")

        self.max_bytes = max_bytes

    async def execute(self, payload: Payload) -> FilterResponse:
        content_length = payload.get_metadata("content_length") or {}

        value = content_length.get("value")

        if value is not None and value > self.max_bytes:
            return FilterResponse(decision=Decision.REJECT)

        return FilterResponse(decision=Decision.ALLOW)
