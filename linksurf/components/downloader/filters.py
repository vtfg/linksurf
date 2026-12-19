from linksurf.common.constants import TEN_MEGABYTES_IN_BYTES
from linksurf.common.models import MimeType
from linksurf.common.payload import Payload
from linksurf.common.types import Error
from linksurf.components.base import Decision, Filter, FilterResponse


def content_type_from_header(value: str | None) -> str | None:
    return value.split(";", 1)[0].strip() if value else None


class ContentTypeFilter(Filter):
    def __init__(self, allowed: list[MimeType]):
        self.allowed = allowed

    async def execute(self, payload: Payload) -> FilterResponse:
        content_type = content_type_from_header(payload.response.content_type)

        if content_type is None:
            return FilterResponse(error=Error("Unknown content type.", retriable=False))

        decision = Decision.ALLOW if content_type in self.allowed else Decision.REJECT
        return FilterResponse(decision=decision, metadata={"content_type": content_type})


class ContentLengthFilter(Filter):
    """
    Reads and parses the URL's content length from the response headers as bytes.
    """

    def __init__(self, max_bytes: int = TEN_MEGABYTES_IN_BYTES):
        if max_bytes > TEN_MEGABYTES_IN_BYTES:
            raise ValueError(f"Defined maximum content length is higher than allowed (10MB).")

        self.max_bytes = max_bytes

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

        decision = Decision.REJECT if length > self.max_bytes else Decision.ALLOW
        return FilterResponse(
            decision=decision, metadata={"content_length": {"value": length, "chunked": False}},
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
