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
            ("component",),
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
            "Rule, middleware and filter results",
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
            ("component",),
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
            ("outcome",),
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

    def set_outcome(self, outcome: Outcome) -> None:
        if self.outcome not in {Outcome.ERROR, Outcome.CANCELLED}:
            self.outcome = Outcome(outcome)


metrics = Metrics()
_observation = ContextVar("linksurf_observation", default=None)


def current_observation() -> Observation | None:
    return _observation.get()


@contextmanager
def observe(component: str) -> Iterator[Observation]:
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
        metrics.component_duration.labels(component).observe(time.perf_counter() - started)
        metrics.last_completed.labels(component).set(time.time())
        gauge.dec()
        _observation.reset(token)
