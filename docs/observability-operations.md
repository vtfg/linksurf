# Operating metrics and error logs

## Collection

Copy `.env.observability.example` to `.env.observability` and configure the metrics
and Loki write endpoints, tenant/user IDs, and basic-auth passwords. Use
`GRAFANA_METRICS_PASSWORD` for the metrics write token and `GRAFANA_LOGS_PASSWORD`
for the logs write token. These need `metrics:write` and `logs:write` permissions,
respectively. Secrets stay in that environment file. The production profile includes Alloy:

```sh
docker compose --profile development --profile production up --build --scale linksurf=4
```

`MetricsExtension` serves cumulative metrics on port 9100. Alloy discovers labeled
workers within this Compose project, scrapes each independently every 10 seconds
and remote-writes the samples. Alloy's own metrics report collector health and
remote-write pressure. Its metrics WAL is retained for up to eight hours.

All application events remain visible in terminal/container output. Alloy collects
worker JSON logs and drops non-error records before writing to Loki. Exceptions
are included as stacktraces in the structured error record. Logging is not filtered
by `LoggingListener` or by the application logger.

## Grafana

Import `observability/grafana/linksurf.json` and select the Prometheus and Loki
data sources. The dashboard groups fleet state, components, HTTP/queues and
collector delivery into collapsible sections. Environment filters and worker
`instance` labels allow fleet aggregation without putting URL or crawl identifiers
in metric labels. The **Logs** link opens Loki for error inspection.

Merge `observability/grafana/datasources.yaml` into existing Loki provisioning,
replacing the query URL and UID as needed. Import `observability/rules/linksurf.yml`
into Prometheus or Grafana Cloud Metrics. Configure alert contact points separately.
Adjust the expected worker count in `LinksurfMissingWorkers` for the deployed fleet.

## Verification

```sh
poetry run pytest -q
poetry run python scripts/validate_observability.py
poetry run python scripts/check_observability.py
```

The validation script checks the pinned Alloy configuration, dashboard PromQL,
recording/alert rules and the actual collector healthcheck. The crawl check starts
isolated MongoDB, Redis, RabbitMQ and MinIO containers and four Python pipeline
processes. It verifies cumulative worker metrics, component execution histories,
scheduling idempotence, terminal-state ordering, pending-work restoration and
activation of existing crawls. The test fixture uses a local HTTP server and removes
its temporary containers and processes when it finishes.

For a self-hosted dashboard with a real crawler, use the
[local Grafana stack](grafana-local.md).
