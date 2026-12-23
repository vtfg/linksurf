from __future__ import annotations

from dataclasses import asdict, dataclass, field
from datetime import datetime, timezone
from enum import StrEnum
from typing import Any

from pymongo import AsyncMongoClient, UpdateOne
from pymongo.asynchronous.database import AsyncDatabase
from pymongo.errors import DuplicateKeyError

from linksurf.common.constants import (
    MAX_CRAWL_HISTORY_PER_URL,
    MAX_DOMAIN_CONSECUTIVE_LOCKS,
)
from linksurf.common.models import (
    URL,
    BucketModel,
    BucketState,
    ComponentExecution,
    Crawl,
    CrawlStatus,
    ResourceType,
    WorkerModel,
)
from linksurf.common.payload import Payload
from linksurf.common.settings import Settings
from linksurf.observability import observe_write
from linksurf.services.base import Service


class DomainStatus(StrEnum):
    ACTIVE = "active"
    LOCKED = "locked"
    BLOCKED = "blocked"


@dataclass
class DomainMetrics:
    # Counts content languages identified by LanguageFilter.
    languages: dict[str, int] = field(default_factory=dict)


@dataclass
class DomainModel:
    domain: str
    bucket: int
    status: DomainStatus = DomainStatus.ACTIVE
    lock_count: int = 0
    locked_until: datetime | None = None
    blocked_at: datetime | None = None
    blocked_reason: str | None = None
    last_locked_at: datetime | None = None
    metrics: DomainMetrics = field(default_factory=DomainMetrics)


@dataclass
class URLModel:
    address: str
    hash: str
    domain: str
    bucket: int
    priority: int
    correlation_id: str
    crawls: list[Crawl] = field(default_factory=list)
    # Durable work envelope; only URLs with pending work are schedulable.
    pending: dict[str, Any] | None = None
    discovered_at: datetime = field(default_factory=lambda: datetime.now(timezone.utc))


@dataclass(frozen=True)
class PendingWorkStats:
    count: int = 0
    oldest_started_at: datetime | None = None


class Database(Service):
    NAME = "database"

    async def get_pending_work_stats(self) -> PendingWorkStats:
        """
        Count all durable pending URLs and find the oldest pending crawl.
        """

        raise NotImplementedError()

    async def register_url(self, url: URLModel) -> bool:
        """
        Save a URL to the database.

        Insert-only admission: crawl, Frontier execution and pending work are atomic.
        """

        raise NotImplementedError()

    async def start_crawl(self, hash: str, crawl: Crawl) -> None:
        """
        Appends a `crawl` entry as the newest entry for the URL document identified by `hash`,
        bounded to the last MAX_CRAWL_HISTORY_PER_URL.

        Ensures the document exist first.
        """

        raise NotImplementedError()

    async def activate_crawl(self, hash: str, crawl_id: str, *, retrying: bool = False) -> bool:
        """
        Activate an existing crawl by ID and consume its matching pending work.
        """

        raise NotImplementedError()

    async def update_crawl(
            self, crawl_id: str, execution: ComponentExecution, fields: dict[str, Any], *, url_hash: str,
    ) -> bool:
        """
        Records a component `execution` entry into the crawl identified by `crawl_id`, overwriting any existing
        entry for the same component (only happens on retries).

        The `fields` dict applies patches to the crawl-level attributes (request, response, content, redirects, etc.).
        """

        raise NotImplementedError()

    async def save_domain(self, domain: str, bucket: int) -> None:
        """
        Ensures a domain record exists, creating one with active status if it doesn't already exist yet.
        Doesn't overwrite existing lock state.
        """

        raise NotImplementedError()

    async def get_distinct_domains(self, excluded: list[str], buckets: list[int], limit: int) -> list[str]:
        """
        Queries and returns a list of N (`limit`) distinct domains owned by one of the given `buckets`, excluding those in `excluded`.

        Domains are ordered by average pending URLs' priority.
        """

        raise NotImplementedError()

    async def get_domain_urls(self, domain: str, limit: int) -> list[URLModel]:
        """
        Gets a list of N (`limit`) pending URLs for a domain after ordering by priority.
        """

        raise NotImplementedError()

    async def get_pending_domain_batches(
            self,
            excluded: list[str],
            buckets: list[int],
            *,
            domain_limit: int,
            urls_per_domain: int,
    ) -> list[tuple[str, list[Payload]]]:
        """
        Rank pending domains by average priority and fetch their highest-priority URLs.
        """

        raise NotImplementedError()

    async def get_excluded_domains(self) -> list[str]:
        """
        Returns domains that shouldn't be crawled right now: permanently blocked ones, and
        temporarily locked ones still within their lock window.
        """

        raise NotImplementedError()

    async def lock_domain(self, domain: str, until: datetime, reason: str) -> DomainStatus:
        """
        Registers a lock-triggering failure for a domain, incrementing its consecutive lock
        count. Escalates to a permanent block once MAX_DOMAIN_CONSECUTIVE_LOCKS is reached.

        Returns the domain's resulting status.
        """

        raise NotImplementedError()

    async def unlock_domain(self, domain: str) -> None:
        """
        Resets a domain's consecutive lock count back to zero after a non-locking request.
        """

        raise NotImplementedError()

    async def record_language(self, domain: str, language: str, allowed: bool,
                              threshold: int = 5) -> DomainStatus | None:
        """
        Increments the domain's page count for a language.

        Blocks the domain if language isn't allowed and its count reaches the defined threshold.
        """

        raise NotImplementedError()

    async def ensure_bucket_records(self, count: int) -> None:
        raise NotImplementedError()

    async def upsert_worker(self, worker: WorkerModel) -> None:
        """
        Refresh a worker lease or reject a live lease held by another process.
        """

        raise NotImplementedError()

    async def get_live_workers(self, now: datetime) -> list[WorkerModel]:
        raise NotImplementedError()

    async def delete_worker(self, worker_id: str) -> None:
        raise NotImplementedError()

    async def delete_expired_workers(self, now: datetime) -> int:
        raise NotImplementedError()

    async def get_buckets(self) -> list[BucketModel]:
        raise NotImplementedError()

    async def get_owned_buckets(self, worker_id: str) -> list[BucketModel]:
        raise NotImplementedError()

    async def set_bucket_assignment(self, bucket_id: int, owner_id: str | None,
                                    state: BucketState, successor_id: str | None = None) -> None:
        raise NotImplementedError()

    async def mark_bucket_draining(self, bucket_id: int, owner_id: str,
                                   successor_id: str) -> bool:
        raise NotImplementedError()

    async def promote_drained_bucket(self, bucket_id: int, owner_id: str,
                                     successor_id: str) -> bool:
        raise NotImplementedError()

    async def sync_owned_bucket_states(self, worker_id: str, states: dict[int, BucketState]) -> None:
        raise NotImplementedError()


class MongoDatabase(Database):
    def __init__(self, url: str, name: str = "linksurf"):
        self.uri = url
        self.name = name
        self._client: AsyncMongoClient | None = None
        self._database: AsyncDatabase | None = None

    async def on_start(self, settings: Settings):
        client = AsyncMongoClient(self.uri, tz_aware=True)
        database = client[self.name]

        await client.aconnect()

        await client.admin.command('ping')
        await database["urls"].create_index("hash", unique=True)
        await database["urls"].create_index([("bucket", 1), ("domain", 1), ("priority", -1)])
        await database["urls"].create_index(
            "pending.crawl_started_at",
            partialFilterExpression={"pending": {"$type": "object"}},
        )
        await database["urls"].create_index(
            [("bucket", 1), ("domain", 1), ("priority", -1)],
            name="pending_bucket_domain_priority",
            partialFilterExpression={"pending": {"$type": "object"}},
        )
        await database["urls"].create_index(
            [("domain", 1), ("priority", -1)],
            name="pending_domain_priority",
            partialFilterExpression={"pending": {"$type": "object"}},
        )

        self._client = client
        self._database = database

    async def on_stop(self):
        if self._client is not None:
            await self._client.aclose()
            self._database = None
            self._client = None

    async def get_pending_work_stats(self) -> PendingWorkStats:
        if self._database is None:
            raise RuntimeError("Service not started.")

        cursor = await self._database["urls"].aggregate([
            {"$match": {"pending": {"$type": "object"}}},
            {"$group": {
                "_id": None,
                "count": {"$sum": 1},
                "oldest": {"$min": "$pending.crawl_started_at"},
            }},
        ], maxTimeMS=5000)
        documents = await cursor.to_list(length=1)

        if not documents:
            return PendingWorkStats()

        document = documents[0]

        return PendingWorkStats(
            count=document["count"],
            oldest_started_at=datetime.fromisoformat(document["oldest"]) if document["oldest"] else None,
        )

    async def register_url(self, url: URLModel) -> bool:
        if self._client is None or self._database is None:
            raise RuntimeError("Service not started.")

        with observe_write(type(self).__name__, "register_url"):
            try:
                result = await self._database["urls"].update_one(
                    {"hash": url.hash},
                    {"$setOnInsert": asdict(url)},
                    upsert=True,
                )

                if result.upserted_id is not None:
                    return True
            except DuplicateKeyError:
                # Another admission already inserted this hash; never replace its work.
                pass

            existing = await self._database["urls"].find_one({"hash": url.hash}, {"crawls.id": 1})

            return bool(
                existing and url.crawls and any(
                    crawl["id"] == url.crawls[-1].id for crawl in existing.get("crawls", []))
            )

    async def start_crawl(self, hash: str, crawl: Crawl) -> None:
        if self._database is None:
            raise RuntimeError("Service not started.")

        document = await self._database["urls"].find_one({"hash": hash})

        if document is None:
            raise ValueError(f"No URL document found for hash {hash}.")

        if document.get("pending") or any(item["id"] == crawl.id for item in document.get("crawls", [])):
            return

        history = document.get("crawls", [])

        if history:
            crawl.resource = ResourceType(history[-1].get("resource", crawl.resource))

        payload = Payload(URL(document["address"]), crawl_id=crawl.id, priority=document.get("priority", 0),
                          crawl_started_at=crawl.started_at, resource=crawl.resource)

        await self._database["urls"].update_one(
            {"hash": hash, "crawls.id": {"$ne": crawl.id}, "pending": None},
            {
                "$push": {"crawls": {"$each": [asdict(crawl)], "$slice": -MAX_CRAWL_HISTORY_PER_URL}},
                "$set": {"pending": payload.to_dict()},
            },
        )

    async def activate_crawl(self, hash: str, crawl_id: str, *, retrying: bool = False) -> bool:
        if self._database is None:
            raise RuntimeError("Service not started.")

        states = [CrawlStatus.PENDING.value, CrawlStatus.IN_PROGRESS.value]

        if retrying:
            states.append(CrawlStatus.ERRORED.value)

        result = await self._database["urls"].update_one(
            {
                "hash": hash,
                "crawls": {"$elemMatch": {"id": crawl_id, "status": {"$in": states}}},
                "$or": [{"pending.crawl_id": crawl_id}, {"pending": None}],
            },
            {"$set": {"crawls.$[crawl].status": CrawlStatus.IN_PROGRESS.value, "pending": None}},
            array_filters=[{"crawl.id": crawl_id}],
        )

        return result.matched_count > 0

    async def update_crawl(
            self, crawl_id: str, execution: ComponentExecution, fields: dict[str, Any], *, url_hash: str,
    ) -> bool:
        if self._database is None:
            raise RuntimeError("Service not started.")

        terminal_statuses = [
            CrawlStatus.SKIPPED.value,
            CrawlStatus.REDIRECTED.value,
            CrawlStatus.ERRORED.value,
            CrawlStatus.SUCCEEDED.value,
        ]

        # One atomic pipeline replaces this component's latest execution and patches state.
        # Terminal state cannot be downgraded by an upstream writer arriving after publication.
        component_executions = {
            "$filter": {
                "input": "$$crawl.components",
                "as": "execution",
                "cond": {"$eq": ["$$execution.component", execution.component]},
            },
        }
        latest_finished_at = {
            "$max": {
                "$map": {
                    "input": component_executions,
                    "as": "old",
                    "in": "$$old.finished_at",
                },
            },
        }
        newer_execution_exists = {"$gt": [latest_finished_at, {"$literal": execution.finished_at}]}

        patch = {key: {"$literal": value} for key, value in fields.items() if key not in {"status", "finished_at"}}
        patch["components"] = {
            "$concatArrays": [
                {
                    "$filter": {
                        "input": "$$crawl.components",
                        "as": "execution",
                        "cond": {"$ne": ["$$execution.component", execution.component]},
                    },
                },
                {"$literal": [asdict(execution)]},
            ],
        }

        if "status" in fields:
            patch["status"] = {
                "$cond": [
                    {"$in": ["$$crawl.status", terminal_statuses]},
                    "$$crawl.status",
                    {"$literal": fields["status"]},
                ],
            }

        if "finished_at" in fields:
            patch["finished_at"] = {
                "$cond": [
                    {"$in": ["$$crawl.status", terminal_statuses]},
                    "$$crawl.finished_at",
                    {"$literal": fields["finished_at"]},
                ],
            }

        update_pipeline = [
            {
                "$set": {
                    "crawls": {
                        "$map": {
                            "input": "$crawls",
                            "as": "crawl",
                            "in": {
                                "$cond": [
                                    {
                                        "$and": [
                                            {"$eq": ["$$crawl.id", crawl_id]},
                                            {"$not": [newer_execution_exists]},
                                        ]
                                    },
                                    {"$mergeObjects": ["$$crawl", patch]},
                                    "$$crawl",
                                ],
                            },
                        },
                    },
                },
            }
        ]

        with observe_write(type(self).__name__, "update_crawl"):
            previous = await self._database["urls"].find_one_and_update(
                {"hash": url_hash, "crawls.id": crawl_id},
                update_pipeline,
                return_document=False,
            )

        if previous is None:
            return False

        old = next(crawl for crawl in previous["crawls"] if crawl["id"] == crawl_id)
        stale = any(
            item["component"] == execution.component
            and item.get("finished_at")
            and item["finished_at"] > execution.finished_at
            for item in old["components"]
        )

        return not stale and fields.get("status") in terminal_statuses and old.get("status") not in terminal_statuses

    async def save_domain(self, domain: str, bucket: int) -> None:
        if self._client is None:
            raise RuntimeError("Service not started.")

        await self._database["domains"].update_one(
            {"domain": domain},
            {"$setOnInsert": asdict(DomainModel(domain=domain, bucket=bucket))},
            upsert=True,
        )

    @staticmethod
    def _rank_pending_domains(excluded: list[str], buckets: list[int], limit: int) -> list[dict[str, Any]]:
        return [
            {
                "$match": {
                    "domain": {"$nin": excluded},
                    "bucket": {"$in": buckets},
                    "pending": {"$type": "object"},
                },
            },
            {"$group": {"_id": "$domain", "avgPriority": {"$avg": "$priority"}}},
            {"$sort": {"avgPriority": -1, "_id": 1}},
            {"$limit": limit},
        ]

    async def get_distinct_domains(self, excluded: list[str], buckets: list[int], limit: int) -> list[str]:
        if self._client is None:
            raise RuntimeError("Service not started.")

        cursor = await self._database["urls"].aggregate(self._rank_pending_domains(excluded, buckets, limit))
        documents = await cursor.to_list(length=limit)

        return [document["_id"] for document in documents]

    async def get_pending_domain_batches(
            self,
            excluded: list[str],
            buckets: list[int],
            *,
            domain_limit: int,
            urls_per_domain: int,
    ) -> list[tuple[str, list[Payload]]]:
        if self._client is None:
            raise RuntimeError("Service not started.")

        pipeline = self._rank_pending_domains(excluded, buckets, domain_limit)

        pipeline.append({
            "$lookup": {
                "from": "urls",
                "localField": "_id",
                "foreignField": "domain",
                "pipeline": [
                    {"$match": {"pending": {"$type": "object"}}},
                    {"$sort": {"priority": -1}},
                    {"$limit": urls_per_domain},
                    {"$project": {"_id": 0, "pending": 1}},
                ],
                "as": "urls",
            },
        })

        cursor = await self._database["urls"].aggregate(pipeline)
        documents = await cursor.to_list(length=domain_limit)

        return [
            (document["_id"], [Payload.from_dict(url["pending"]) for url in document["urls"]])
            for document in documents
        ]

    async def get_domain_urls(self, domain: str, limit: int) -> list[URLModel]:
        if self._client is None:
            raise RuntimeError("Service not started.")

        cursor = (
            self._database["urls"]
            .find({"domain": domain, "pending": {"$type": "object"}})
            .sort("priority", -1)
            .limit(limit)
        )
        documents = await cursor.to_list(length=limit)

        urls: list[URLModel] = []

        for document in documents:
            url = URLModel(
                address=document["address"],
                hash=document["hash"],
                domain=document["domain"],
                bucket=document["bucket"],
                priority=document["priority"],
                correlation_id=document["correlation_id"],
                crawls=[Crawl.from_dict(crawl) for crawl in document["crawls"]],
                pending=document.get("pending"),
                discovered_at=document["discovered_at"],
            )

            urls.append(url)

        return urls

    async def get_excluded_domains(self) -> list[str]:
        if self._client is None:
            raise RuntimeError("Service not started.")

        now = datetime.now(timezone.utc)

        cursor = self._database["domains"].find(
            {"$or": [
                {"status": DomainStatus.BLOCKED.value},
                {"status": DomainStatus.LOCKED.value, "locked_until": {"$gt": now}},
            ]},
            {"domain": 1},
        )
        documents = await cursor.to_list(length=None)

        return [document["domain"] for document in documents]

    async def lock_domain(self, domain: str, until: datetime, reason: str) -> DomainStatus:
        if self._client is None:
            raise RuntimeError("Service not started.")

        status = DomainStatus.LOCKED

        result = await self._database["domains"].find_one_and_update(
            {"domain": domain},
            {
                "$inc": {"lock_count": 1},
                "$set": {"status": status.value, "locked_until": until, "last_locked_at": datetime.now(timezone.utc)},
            },
            upsert=True,
            return_document=True,
        )

        if result["lock_count"] >= MAX_DOMAIN_CONSECUTIVE_LOCKS:
            status = DomainStatus.BLOCKED

            await self._database["domains"].update_one(
                {"domain": domain},
                {"$set": {
                    "status": status.value,
                    "blocked_at": datetime.now(timezone.utc),
                    "blocked_reason": reason,
                    "locked_until": None,
                }},
            )

        return status

    async def unlock_domain(self, domain: str) -> None:
        if self._client is None:
            raise RuntimeError("Service not started.")

        await self._database["domains"].update_one(
            {"domain": domain, "lock_count": {"$gt": 0}},
            {"$set": {"status": DomainStatus.ACTIVE.value, "lock_count": 0, "locked_until": None}},
        )

    async def record_language(self, domain: str, language: str, allowed: bool,
                              threshold: int = 5) -> None:
        if self._client is None:
            raise RuntimeError("Service not started.")

        result = await self._database["domains"].find_one_and_update(
            {"domain": domain},
            {"$inc": {f"metrics.languages.{language}": 1}},
            upsert=True,
            return_document=True,
        )

        if allowed:
            return None

        count = result["metrics"]["languages"][language]

        if count < threshold:
            return None

        await self._database["domains"].update_one(
            {"domain": domain},
            {"$set": {
                "status": DomainStatus.BLOCKED.value,
                "blocked_at": datetime.now(timezone.utc),
                "blocked_reason": f"Found {count} pages for disallowed language ({language}).",
            }},
        )

        return None

    async def ensure_bucket_records(self, count: int) -> None:
        if self._database is None:
            raise RuntimeError("Service not started.")

        buckets = self._database["buckets"]

        now = datetime.now(timezone.utc)
        operations = [
            UpdateOne(
                {"_id": bucket_id},
                {"$setOnInsert": {
                    "state": BucketState.UNASSIGNED.value,
                    "owner_id": None,
                    "successor_id": None,
                    "revision": 0,
                    "updated_at": now,
                }},
                upsert=True,
            )
            for bucket_id in range(1, count + 1)
        ]

        await buckets.bulk_write(operations, ordered=False)

    async def upsert_worker(self, worker: WorkerModel) -> None:
        if self._database is None:
            raise RuntimeError("Service not started.")

        await self._database["workers"].update_one(
            {"_id": worker.id},
            {
                "$set": {
                    "status": worker.status.value,
                    "heartbeat_at": worker.heartbeat_at,
                    "expires_at": worker.expires_at,
                    "metadata": worker.metadata,
                },
                "$setOnInsert": {"started_at": worker.started_at},
            },
            upsert=True,
        )

    async def get_live_workers(self, now: datetime) -> list[WorkerModel]:
        if self._database is None:
            raise RuntimeError("Service not started.")

        cursor = self._database["workers"].find({"expires_at": {"$gt": now}}).sort("_id", 1)

        return [WorkerModel.from_dict(document) async for document in cursor]

    async def delete_worker(self, worker_id: str) -> None:
        if self._database is None:
            raise RuntimeError("Service not started.")

        await self._database["workers"].delete_one({"_id": worker_id})

    async def delete_expired_workers(self, now: datetime) -> int:
        if self._database is None:
            raise RuntimeError("Service not started.")

        result = await self._database["workers"].delete_many({"expires_at": {"$lte": now}})

        return result.deleted_count

    async def get_buckets(self) -> list[BucketModel]:
        if self._database is None:
            raise RuntimeError("Service not started.")

        cursor = self._database["buckets"].find().sort("_id", 1)

        return [BucketModel.from_dict(document) async for document in cursor]

    async def get_owned_buckets(self, worker_id: str) -> list[BucketModel]:
        if self._database is None:
            raise RuntimeError("Service not started.")

        cursor = self._database["buckets"].find({"owner_id": worker_id}).sort("_id", 1)

        return [BucketModel.from_dict(document) async for document in cursor]

    async def set_bucket_assignment(self, bucket_id: int, owner_id: str | None, state: BucketState,
                                    successor_id: str | None = None) -> None:
        if self._database is None:
            raise RuntimeError("Service not started.")

        await self._database["buckets"].update_one(
            {"_id": bucket_id},
            {
                "$set": {
                    "owner_id": owner_id,
                    "successor_id": successor_id,
                    "state": state.value,
                    "updated_at": datetime.now(timezone.utc),
                },
                "$inc": {"revision": 1},
            },
        )

    async def mark_bucket_draining(self, bucket_id: int, owner_id: str, successor_id: str) -> bool:
        if self._database is None:
            raise RuntimeError("Service not started.")

        result = await self._database["buckets"].update_one(
            {
                "_id": bucket_id,
                "owner_id": owner_id,
                "state": {"$in": [BucketState.ACTIVE.value, BucketState.IDLE.value]},
            },
            {
                "$set": {
                    "state": BucketState.DRAINING.value,
                    "successor_id": successor_id,
                    "updated_at": datetime.now(timezone.utc),
                },
                "$inc": {"revision": 1},
            },
        )

        return result.modified_count == 1

    async def promote_drained_bucket(self, bucket_id: int, owner_id: str, successor_id: str) -> bool:
        if self._database is None:
            raise RuntimeError("Service not started.")

        result = await self._database["buckets"].update_one(
            {
                "_id": bucket_id,
                "owner_id": owner_id,
                "successor_id": successor_id,
                "state": BucketState.DRAINING.value,
            },
            {
                "$set": {
                    "owner_id": successor_id,
                    "successor_id": None,
                    "state": BucketState.IDLE.value,
                    "updated_at": datetime.now(timezone.utc),
                },
                "$inc": {"revision": 1},
            },
        )

        return result.modified_count == 1

    async def sync_owned_bucket_states(self, worker_id: str, states: dict[int, BucketState]) -> None:
        if self._database is None:
            raise RuntimeError("Service not started.")

        now = datetime.now(timezone.utc)

        operations = [
            UpdateOne(
                {
                    "_id": bucket_id,
                    "owner_id": worker_id,
                    "state": {"$in": [BucketState.ACTIVE.value, BucketState.IDLE.value]},
                },
                {"$set": {"state": state.value, "updated_at": now}},
            )
            for bucket_id, state in states.items()
        ]

        if operations:
            await self._database["buckets"].bulk_write(operations, ordered=False)
