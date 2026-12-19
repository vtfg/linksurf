import asyncio

from langdetect import detect, LangDetectException

from linksurf.common.models import Language
from linksurf.common.payload import Payload
from linksurf.common.settings import Settings
from linksurf.common.types import Error
from linksurf.components.base import Decision, Filter, FilterResponse
from linksurf.services import Database, Services

TEXT_SAMPLE_MAX_CHARS = 2000


class LanguageDetectionFilter(Filter):
    """
    Detects the content's language. Checks the extracted metadata language attribute first,
    falls back to text-based detection using `langdetect`.

    Must run after the Parser's extraction, since it depends on payload.content.extracted.
    """

    async def execute(self, payload: Payload) -> FilterResponse:
        extracted = payload.content.extracted if payload.content else None

        if not extracted:
            return FilterResponse(decision=Decision.ALLOW, metadata={"language": None})

        code = self._from_html_attribute(extracted)

        if code is None:
            code = await asyncio.to_thread(self._from_text, extracted)

        return FilterResponse(decision=Decision.ALLOW, metadata={"language": code})

    def _from_html_attribute(self, extracted: dict) -> str | None:
        metadata = extracted.get("metadata") or {}
        lang = metadata.get("language")

        if not lang:
            return None

        # take the primary subtag: "pt-BR" -> "pt", "en_US" -> "en"
        primary = lang.strip().lower().replace("_", "-").split("-")[0]

        return primary or None

    def _from_text(self, extracted: dict) -> str | None:
        text = extracted.get("text")

        if not text:
            return None

        try:
            return detect(text[:TEXT_SAMPLE_MAX_CHARS])
        except LangDetectException:
            return None


class LanguageFilter(Filter):
    """
    Basic language filter that uses the code returned from the LanguageDetectionFilter.

    Records the language metric to the domain's Database record.
    """

    database: Database

    def __init__(self, allowed: list[Language]):
        self.allowed = allowed

    async def on_start(self, settings: Settings, services: Services):
        self.database = services.database

    async def execute(self, payload: Payload) -> FilterResponse:
        code = payload.get_metadata("language")

        try:
            language = Language(code)
        except ValueError:
            language = None

        if language is not None:
            try:
                await self.database.record_language(payload.url.domain, language.value,
                                                    allowed=language in self.allowed)
            except Exception as e:
                return FilterResponse(error=Error("Failed to record language metric.", retriable=True, exception=e))

        return FilterResponse(decision=Decision.ALLOW if language in self.allowed else Decision.REJECT)
