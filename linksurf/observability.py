from __future__ import annotations

import asyncio
import time
from contextlib import contextmanager
from contextvars import ContextVar
from enum import StrEnum
from typing import Iterator

from prometheus_client import (
    CollectorRegistry,
    Counter,
    Gauge,
    GCCollector,
    Histogram,
    PlatformCollector,
    ProcessCollector,
)

from linksurf.common.models import FilterExecution, ResourceType

DURATION_BUCKETS = (0.001, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10, 30, 60)
QUEUE_BUCKETS = (0.1, 1, 5, 10, 30, 60, 120, 300, 600, 1800, 3600)


class Outcome(StrEnum):
    SUCCESS = "success"
    REJECTED = "rejected"
    DUPLICATE = "duplicate"
    ERROR = "error"
    CANCELLED = "cancelled"


class Metrics:
    def __init__(self):
        self.registry = CollectorRegistry()

        GCCollector(registry=self.registry)
        PlatformCollector(registry=self.registry)
        ProcessCollector(registry=self.registry)

        self.component_executions = Counter(
            "linksurf_component_executions_total",
            "Completed component attempts",
            ("component", "outcome"),
            registry=self.registry,
        )

        self.component_duration = Histogram(
            "linksurf_component_executions_duration_seconds",
            "Component attempt duration",
            ("component", "resource"),
            buckets=DURATION_BUCKETS,
            registry=self.registry,
        )

        self.component_in_flight = Gauge(
            "linksurf_component_in_flight",
            "Active component attempts",
            ("component",),
            registry=self.registry,
        )

        self.executor_results = Counter(
            "linksurf_executor_results_total",
            "Rule and filter results",
            ("component", "kind", "executor", "outcome"),
            registry=self.registry,
        )

        self.http_requests = Counter(
            "linksurf_http_requests_total",
            "Outbound requests",
            ("component", "status_class", "error_category", "status_code"),
            registry=self.registry,
        )

        self.http_duration = Histogram(
            "linksurf_http_requests_duration_seconds",
            "Outbound request duration",
            ("component", "resource"),
            buckets=DURATION_BUCKETS,
            registry=self.registry,
        )

        self.download_bytes = Counter(
            "linksurf_download_bytes_total",
            "Downloaded bytes",
            ("component",),
            registry=self.registry,
        )

        self.crawl_completions = Counter(
            "linksurf_crawl_completions_total",
            "Terminal crawls",
            ("outcome", "resource"),
            registry=self.registry,
        )

        self.crawl_uploaded_objects = Counter(
            "linksurf_crawl_uploaded_objects_total",
            "Uploaded crawl bodies attributed to a persisted terminal crawl outcome",
            ("outcome",),
            registry=self.registry,
        )

        self.crawl_uploaded_bytes = Counter(
            "linksurf_crawl_uploaded_bytes_total",
            "Bytes uploaded after optional compression, attributed to a persisted terminal crawl outcome",
            ("outcome",),
            registry=self.registry,
        )

        for outcome in ("skipped", "redirected", "errored", "succeeded"):
            self.crawl_uploaded_objects.labels(outcome)
            self.crawl_uploaded_bytes.labels(outcome)

            for resource in ResourceType:
                self.crawl_completions.labels(outcome, resource.value)

        self.crawl_duration = Histogram(
            "linksurf_crawl_duration_seconds",
            "Admitted crawl duration including persistent queue wait",
            ("outcome",),
            buckets=(*QUEUE_BUCKETS, 7200, 21600, 86400, 604800),
            registry=self.registry,
        )

        self.pipeline = Counter(
            "linksurf_pipeline_urls_total",
            "URL processing events by pipeline stage",
            ("stage",),
            registry=self.registry,
        )

        for stage in ("discovered", "admitted", "downloaded", "parsed", "stored"):
            self.pipeline.labels(stage)

        self.pending_urls = Gauge(
            "linksurf_pending_urls",
            "Global URLs with durable pending work; aggregate worker snapshots with max",
            registry=self.registry,
        )

        self.pending_oldest_age = Gauge(
            "linksurf_pending_oldest_age_seconds",
            "Age of the oldest durable pending crawl at collection time",
            registry=self.registry,
        )

        self.backlog_collected_at = Gauge(
            "linksurf_backlog_last_collected_timestamp_seconds",
            "Last successful durable backlog snapshot",
            registry=self.registry,
        )

        self.pending_urls.set(float("nan"))
        self.pending_oldest_age.set(float("nan"))
        self.backlog_collected_at.set(float("nan"))

        self.content_size = Histogram(
            "linksurf_content_size_bytes",
            "Downloaded response body size",
            ("resource",),
            buckets=(1024, 4096, 16384, 65536, 262144, 1048576, 4194304, 16777216, 67108864),
            registry=self.registry,
        )

        self.content_types = Counter(
            "linksurf_content_types_total",
            "Downloaded page responses by normalized MIME type",
            ("mime_type",),
            registry=self.registry,
        )

        self.content_languages = Counter(
            "linksurf_content_languages_total",
            "Parsed pages by two-letter language code or unknown",
            ("language",),
            registry=self.registry,
        )

        self.content_links = Histogram(
            "linksurf_content_links",
            "Links extracted per resource before deduplication",
            ("resource",),
            buckets=(0, 1, 5, 10, 25, 50, 100, 250, 500, 1000, 2500, 5000, 10000, 50000),
            registry=self.registry,
        )

        self.broker_publish_confirm_duration = Histogram(
            "linksurf_broker_publish_confirm_duration_seconds",
            "RabbitMQ publish-confirm wait by destination queue",
            ("queue",),
            buckets=(*DURATION_BUCKETS, 120, 300, 600),
            registry=self.registry,
        )

        self.redis_seen_check_duration = Histogram(
            "linksurf_redis_seen_check_duration_seconds",
            "Redis seen-URL lookup duration by command",
            ("command",),
            buckets=(*DURATION_BUCKETS, 120, 300, 600),
            registry=self.registry,
        )

        self.write_operations = Counter(
            "linksurf_storage_writes_total",
            "Critical database and object-storage write operations",
            ("service", "operation", "outcome"),
            registry=self.registry,
        )

        self.write_duration = Histogram(
            "linksurf_storage_writes_duration_seconds",
            "Critical database and object-storage write duration",
            ("service", "operation"),
            buckets=DURATION_BUCKETS,
            registry=self.registry,
        )

        self.network_failures = Counter(
            "linksurf_network_failures_total",
            "Network failures by source and bounded cause",
            ("source", "category"),
            registry=self.registry,
        )

        self.last_completed = Gauge(
            "linksurf_component_executions_last_completed_timestamp_seconds",
            "Last completed attempt",
            ("component",),
            registry=self.registry,
        )

        self.queue_depth = Gauge(
            "linksurf_queue_items",
            "Local queued work",
            registry=self.registry,
        )

        self.queue_wait = Histogram(
            "linksurf_queue_items_wait_duration_seconds",
            "Local queue wait",
            buckets=QUEUE_BUCKETS,
            registry=self.registry,
        )

        self.active_domains = Gauge(
            "linksurf_active_domains",
            "Domains in local queues",
            registry=self.registry,
        )

        self.worker_state = Gauge(
            "linksurf_worker_state",
            "Worker readiness and draining state",
            ("state",),
            registry=self.registry,
        )

        self.owned_buckets = Gauge(
            "linksurf_worker_owned_buckets",
            "Owned bucket count",
            registry=self.registry,
        )

        self.event_loop_lag = Gauge(
            "linksurf_event_loop_lag_seconds",
            "Event loop scheduling lag",
            registry=self.registry,
        )


class Observation:
    def __init__(self):
        self.outcome = Outcome.SUCCESS
        self.filters: list[FilterExecution] = []

    def set_outcome(self, outcome: Outcome) -> None:
        if self.outcome not in {Outcome.ERROR, Outcome.CANCELLED}:
            self.outcome = Outcome(outcome)


metrics = Metrics()
_observation = ContextVar("linksurf_observation", default=None)


def current_observation() -> Observation | None:
    return _observation.get()


@contextmanager
def observe(component: str, resource: ResourceType = ResourceType.PAGE) -> Iterator[Observation]:
    observation = Observation()
    token = _observation.set(observation)
    gauge = metrics.component_in_flight.labels(component)
    started = time.perf_counter()
    gauge.inc()

    try:
        yield observation
    except asyncio.CancelledError:
        observation.outcome = Outcome.CANCELLED

        raise
    except BaseException:
        observation.set_outcome(Outcome.ERROR)

        raise
    finally:
        metrics.component_executions.labels(component, observation.outcome.value).inc()
        metrics.component_duration.labels(component, resource.value).observe(time.perf_counter() - started)
        metrics.last_completed.labels(component).set(time.time())
        gauge.dec()
        _observation.reset(token)


@contextmanager
def observe_write(service: str, operation: str) -> Iterator[None]:
    for result in (Outcome.SUCCESS, Outcome.ERROR, Outcome.CANCELLED):
        metrics.write_operations.labels(service, operation, result.value)

    outcome = Outcome.SUCCESS

    with metrics.write_duration.labels(service, operation).time():
        try:
            yield
        except asyncio.CancelledError:
            outcome = Outcome.CANCELLED

            raise
        except BaseException:
            outcome = Outcome.ERROR

            raise
        finally:
            metrics.write_operations.labels(service, operation, outcome).inc()
