# Metrics and error logs

Workers expose cumulative Prometheus metrics through `MetricsExtension` on port 9100.
Alloy discovers each labeled worker, scrapes it every 10 seconds and forwards samples
to Prometheus or Grafana Cloud. Grafana provides one dashboard with worker, component,
HTTP/queue and collector sections.

## Measurements

- Component attempts: total executions by outcome, duration histograms
  and in-flight gauges.
- Rules and filters: results by component, executor class, kind and outcome.
  Rule and filter finish events set `allowed` to true for `success` and false for `rejected`.
  Failures use `error`, and interrupted executions use `cancelled`.
  Executors skipped by an earlier result are not counted.
- HTTP: fetches by final status code, status class and error category, total fetch duration and final response bytes.
  Followed redirects count as one fetch; transport failures use `error` and cancellations use `cancelled`.
  IPinfo lookups opt out of HTTP metrics, including request durations and response bytes.
- Scheduling: local queue depth, wait duration and active domains.
- Workers: readiness, draining state, owned buckets, event-loop lag and process metrics.
- Crawls: terminal completion counts, independent from individual component attempts.
- Crawl progress: end-to-end duration from admission through durable terminal completion,
  including queue time, plus discovered/admitted/downloaded/parsed/stored processing event counts.
- Durable backlog: global pending URL count, oldest pending crawl age and snapshot freshness.
  `MetricsExtension` polls MongoDB every 30 seconds with a timeout; scraping performs no database I/O.
  Snapshots are global, so dashboard queries use `max` across workers instead of summing them.
  A partial index covers pending crawl timestamps. This backlog excludes broker messages and
  crawls already activated by Downloader; buffered but not activated URLs remain included.
- Content: Downloader response-size histograms and normalized MIME types; parsed language
  counts and extracted links per page before link deduplication. Error/redirect response bodies
  are included in size/type measurements; robots.txt and IPinfo are excluded.
- Network: HTTP and DNS availability probe failures by bounded cause. Chained DNS and TLS
  exceptions are preserved as categories; opaque proxy errors may only identify a connection failure.
- Critical writes: operation counts, failures/cancellations and duration for MongoDB admission,
  crawl updates and S3 uploads. Handled admission conflicts are successful idempotent operations.
- Broker confirms measure the worker's wait per RabbitMQ message, grouped by destination queue. One
  message can carry up to 32 URLs. Timing starts after acquiring a bulk publish slot.
- Redis seen checks measure the worker's wait per Redis command. `SISMEMBER` checks one URL and
  `SMISMEMBER` checks a batch. Both service timers include failed and cancelled waits.

Component metrics use a bounded `component` label. Outcomes are `success`, `rejected`, `duplicate`, `error`
and `cancelled`. Errors and cancellation take precedence over normal outcomes.
URLs, crawl IDs, correlation IDs and exception messages never become metric labels.

The Components section includes completed run counts, average execution time and
result percentages for each rule and filter within its component. The Services section shows write
timings and outcomes alongside mean and p95 latency and operations per second for publish confirms
and seen checks. Publish rates are grouped by destination queue, and seen-check rates are grouped by
Redis command. The HTTP and queues section includes request counts, final HTTP status codes and average
request duration. Counters use `increase()` for the selected time range; durations
are weighted across workers using histogram sums and counts. Result percentages use
the adaptive rate interval and include errors and cancellations in the denominator.
Exact HTTP status codes and executor results require workers running the new instrumentation;
existing component and HTTP duration history remains available.

The dashboard also includes duplicate/rejection percentages, 403/429/503 response percentages,
content distributions and write latency/outcomes. Workers and Crawl progress are initially expanded;
detailed sections are collapsed to keep the overview readable and avoid querying every panel.
Global crawl, backlog, network, content and storage charts use the environment filter;
the component filter applies to charts with a component label.

Pipeline funnel counts represent events in the selected time range, not distinct URLs or a
single cohort: discovered means a candidate delivered to Frontier, admitted means durable
pending work accepted, downloaded means a Downloader 2xx response, parsed means at least one
successful extraction before Parser filters, and stored means a durably
completed successful crawl. Redelivery can repeat candidate/admission/download events. Stored
events and end-to-end timing follow the database's terminal-transition result and are not counted
again on a repeated terminal update. Frontier rejections are not admitted crawl-duration samples.

Response MIME labels use `MimeType` values or `unknown`; language labels are two lowercase
letters or `unknown`. Hosts, URLs, content keys and error messages are never metric labels.
New measurements require restarted workers; historical aggregates cannot reconstruct them.

For a domain investigation, open the **Logs** link and use JSON fields, for example:

```logql
{service_name="linksurf"} | json | url =~ "https?://([^/]+\\.)?example\\.com(:[0-9]+)?(/.*)?"
```

Loki retains only errors, so domain-level successful requests are intentionally not available there.

Dashboard colors are consistent across component and executor results: success is
green, errors red, rejected results orange, duplicates purple and cancellations gray.
Crawl outcomes use the same colors, with skipped crawls orange and redirects blue.
HTTP 2xx responses are green, 1xx/3xx blue, 4xx orange and 5xx red. Ready workers
are green and draining workers orange; health indicators turn red at zero.

`observe()` updates the in-process registry and restores task-local
outcome context on completion, exception or cancellation. Observation performs no
network I/O. Scraping an endpoint reads the same cumulative registry each time.

## Logs

`LoggingListener` logs every application event to the terminal when it is registered.
Terminal output includes normal events, warnings and errors. Structured error records
include the original exception stacktrace when one exists.

The Loki collection pipeline selects only records with level `error`. Error
selection belongs to the collector, not the listener or logger. Exception events
include their stacktrace in that error record. Only bounded operational fields such
as environment and level are indexed as Loki stream labels; URL and worker details
remain in the JSON line.

## Configuration and verification

See [operating instructions](observability-operations.md) for Grafana Cloud and
[self-hosted Grafana](grafana-local.md) to view workers from the main Compose stack.

```sh
poetry run pytest -q
poetry run python scripts/validate_observability.py
poetry run python scripts/check_observability.py
```
