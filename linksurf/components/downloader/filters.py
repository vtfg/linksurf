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
