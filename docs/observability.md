# Metrics and error logs

Workers expose cumulative Prometheus metrics through `MetricsExtension` on port 9100.
Alloy discovers each labeled worker, scrapes it every 10 seconds and forwards samples
to Prometheus or Grafana Cloud. Grafana provides one dashboard with fleet, component,
HTTP/queue and collector sections.

## Measurements

- Component attempts: total executions by outcome, duration histograms
  and in-flight gauges.
- Rules, middlewares and filters: results by component, executor class, kind and outcome.
  Rules and filters return `success` when passed and `rejected` when false. Middleware
  completions use `success`; returned errors and raised exceptions use `error`, and
  interrupted executions use `cancelled`. Executors skipped by an earlier result are not counted.
- HTTP: fetches by final status code, status class and error category, total fetch duration and final response bytes.
  Followed redirects count as one fetch; transport failures use `error` and cancellations use `cancelled`.
  IPinfo lookups opt out of HTTP metrics, including request durations and response bytes.
- Scheduling: local queue depth, wait duration and active domains.
- Workers: readiness, draining state, owned buckets, event-loop lag and process metrics.
- Crawls: terminal completion counts, independent from individual component attempts.

Component metrics use a bounded `component` label. Outcomes are `success`, `rejected`, `duplicate`, `error`
and `cancelled`. Errors and cancellation take precedence over normal outcomes.
URLs, crawl IDs, correlation IDs and exception messages never become metric labels.

The Components section includes completed run counts, average execution time and
result percentages for each rule, middleware and filter within its component. The
HTTP and queues section includes request counts, final HTTP status codes and average
request duration. Counters use `increase()` for the selected time range; durations
are weighted across workers using histogram sums and counts. Result percentages use
the adaptive rate interval and include errors and cancellations in the denominator.
Exact HTTP status codes and executor results require workers running the new instrumentation;
existing component and HTTP duration history remains available.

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
