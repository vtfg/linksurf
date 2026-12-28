from asyncio import Lock
from urllib.parse import urljoin

from linksurf.backqueue import BackQueue
from linksurf.broker.base import Broker
from linksurf.common.constants import MAX_REDIRECT_DEPTH, FIFTY_MEGABYTES_IN_BYTES, TEN_MEGABYTES_IN_BYTES
from linksurf.common.models import (
    HTTPRequest,
    HTTPRequestMetadata,
    MimeType,
    SITEMAP_MIME_TYPES,
    Redirect,
    URL,
    HTTPResponse,
)
from linksurf.common.payload import Content, Payload
from linksurf.common.settings import Settings
from linksurf.common.types import Error
from linksurf.components.base import LooperComponent
from linksurf.components.downloader.filters import ContentTypeFilter
from linksurf.events import CrawlStartEvent
from linksurf.events.bus import EventBus
from linksurf.observability import current_observation, Outcome, metrics
from linksurf.services import Services, Fetcher, BlobStorage, Cache, Database
from linksurf.services.fetcher import ResponseTooLargeError
from linksurf.utils.http import content_type_from_header


class Downloader(LooperComponent):
    NAME = "Downloader"

    back_queue: BackQueue

    database: Database
    blob_storage: BlobStorage
    cache: Cache
    fetcher: Fetcher

    def __init__(self, broker: Broker, back_queue: BackQueue):
        super().__init__(broker)

        self.back_queue = back_queue

        self.filters = [
            ContentTypeFilter(allowed=[MimeType.HTML, *SITEMAP_MIME_TYPES]),
        ]

    async def on_start(self, settings: Settings, services: Services):
        await super().on_start(settings, services)

        self.database = services.database
        self.blob_storage = services.blob_storage
        self.cache = services.cache
        self.fetcher = services.fetcher

        await self.loop(self.back_queue.next, self.download, concurrency=50)

    async def download(self, payload: Payload, lock: Lock) -> Error | None:
        if payload.crawl_id is None:
            await self.back_queue.complete(payload)

            return Error("Payload has no scheduled crawl.", retriable=False)

        try:
            activated = await self.database.activate_crawl(payload.url.hash, payload.crawl_id,
                                                           retrying=payload.retrying)
            if activated is False:
                observation = current_observation()

                if observation:
                    observation.set_outcome(Outcome.DUPLICATE)

                await self.back_queue.complete(payload)

                return None
        except Exception as e:
            await self.back_queue.complete(payload)

            return Error("Database write failed.", retriable=True, exception=e)

        await EventBus().emit(CrawlStartEvent(correlation_id=payload.correlation_id, id=payload.crawl_id,
                                              component=self.NAME, url=payload.url.address))

        async with lock:
            request = HTTPRequest(
                url=payload.url.address, follow_redirects=False,
                max_bytes=FIFTY_MEGABYTES_IN_BYTES if payload.is_sitemap else TEN_MEGABYTES_IN_BYTES,
                metadata=HTTPRequestMetadata(
                    correlation_id=payload.correlation_id, component=self.NAME, resource=payload.resource.value,
                ),
            )

            response: HTTPResponse | None = None
            exception: Exception | None = None

            try:
                response = await self.fetcher.http(request)
            except ResponseTooLargeError as e:
                exception = e

                return Error("Response too large.", retriable=False, exception=e)
            except Exception as e:
                exception = e

                return Error("HTTP fetch failed.", retriable=True, exception=e)
            finally:
                payload.request = request.to_summary()

                await self.back_queue.report(payload, response, exception=exception)

        if response is None:
            return Error("HTTP fetch returned empty response.", retriable=True)

        payload.response = response.to_summary()

        metrics.content_size.labels(payload.resource.value).observe(len(response.body))

        content_type = content_type_from_header(payload.response.content_type)

        try:
            mime_type = MimeType(content_type or "")
        except ValueError:
            mime_type = MimeType.UNKNOWN

        metrics.content_types.labels(mime_type.value).inc()

        if response.is_redirect:
            return await self._handle_redirect(payload, response, request)

        if not response.ok:
            return Error(f"Response has unacceptable status ({response.status_code}).", retriable=False)

        metrics.pipeline.labels("downloaded").inc()

        proceed, error = await self.filter(payload)

        if error is not None:
            return error

        if not proceed:
            return None

        key = f"{payload.url.domain}/{payload.url.hash}/{payload.crawl_id}"

        try:
            stored_bytes = await self.blob_storage.upload(response.body, key, content_type=content_type)
        except Exception as e:
            return Error("Blob upload failed.", retriable=True, exception=e)

        payload.add_metadata("uploaded_blob_bytes", stored_bytes)
        payload.content = Content(key=key, type=mime_type)

        payload.published = True

        await self.publish(f"url.parse.{payload.resource.value}", payload)

        return None

    async def _handle_redirect(self, payload: Payload, response: HTTPResponse, request: HTTPRequest) -> Error | None:
        """
        Records this hop's response and, if under the depth limit, publishes the redirect target back to the Frontier.

        Current crawl ends here with status REDIRECTED (or ERRORED, if the depth limit was hit).
        """

        location = response.headers.get("location")

        if not location:
            return Error("Redirect response missing a Location header.", retriable=False)

        target = URL(urljoin(payload.url.address, location))

        payload.redirects.append(Redirect(
            source=payload.url.address, target=target.address,
            status_code=response.status_code, depth=len(payload.redirects),
        ))

        if payload.redirects[-1].depth >= MAX_REDIRECT_DEPTH:
            return Error("Redirect depth limit exceeded.", retriable=False)

        redirect_payload = Payload(url=target, redirects=payload.redirects, resource=payload.resource)

        await self.publish("url.process", redirect_payload)

        return None
