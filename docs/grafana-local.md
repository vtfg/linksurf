# Self-hosted Grafana

With Linksurf's dependencies running from the main `docker-compose.yml`, start the
local observability stack from the repository root:

```sh
docker compose -f observability/compose.yaml up -d
```

This starts Grafana, Prometheus, Loki and Alloy under the `linksurf-observability`
Compose project, with its own network and data volumes. Alloy also joins the main
stack's `linksurf_network` network and discovers its labeled worker containers.

For Linksurf started with `python linksurf/main.py`, Prometheus scrapes the host's
metrics endpoint at `host.docker.internal:9100` using Docker Desktop's host address.
Check `http://localhost:9100/metrics` to confirm the application's `MetricsExtension`
is running. The host application appears as the `linksurf-host` instance in Grafana.

If the main stack uses a different Compose project name, supply it when starting
the observability stack:

```sh
LINKSURF_COMPOSE_PROJECT=my-project docker compose -f observability/compose.yaml up -d
```

Open the [Linksurf dashboard](http://localhost:3000/d/linksurf). It groups workers,
crawl progress, components, HTTP/queues, content, storage writes and telemetry into
collapsible sections with shared data source, environment and component filters. The dashboard and the Prometheus
and Loki data sources are provisioned automatically.
The localhost anonymous session has Editor access so Explore is available without
logging in; provisioned dashboard files remain read-only.

Docker workers expose metrics on port 9100. Alloy scrapes each Docker worker every
10 seconds and writes to the local Prometheus; Prometheus scrapes the host application
at the same interval. Allow one scrape for counters and gauges and two for rate
graphs. Use the last 15 minutes initially.

Worker instances appear as `linksurf-<short Docker ID>`, for example
`linksurf-a1b2c3d4e5f6`. The ID is stable across container restarts and changes when
the container is recreated. Compose retains its generated container names;
historical metric samples keep their original instance labels.

Terminal/container output includes every registered application event. The **Logs**
dashboard link opens Loki, which stores only errors and their stacktraces. Routine
terminal events are filtered by the collector before they reach Loki. Docker log
collection covers container workers; the host application's logs stay in its terminal.
Logs Drilldown groups container records under the `linksurf` service.
Local metrics and error logs retain seven days.

Alloy encodes `=` as the JSON escape `\u003d` before sending logs to Loki. This
prevents Drilldown's additional logfmt parser from treating traceback source code
as application fields. JSON decoding restores the original text, including URLs
and full exceptions. Keep **Extract fields from logs** enabled to browse JSON fields.
Clear filters previously added from bogus fields such as `follow_redirects`.

Verify ingestion, optionally specifying the expected worker count:

```sh
poetry run python scripts/check_local_grafana.py
poetry run python scripts/check_local_grafana.py --workers 4
docker compose -f observability/compose.yaml ps
```

The check reports component executions and error logs; these can be empty before
the crawler processes URLs or encounters errors.

Stop the observability stack while retaining its data:

```sh
docker compose -f observability/compose.yaml down
```

Manage the crawler and its dependencies through the main `docker-compose.yml`.

Grafana is bound to `127.0.0.1:3000`. Use `GRAFANA_LOCAL_PORT=3300` on startup to
choose another port. Optional local admin credentials are `admin` / `linksurf-local`;
set `GRAFANA_LOCAL_ADMIN_PASSWORD` before first startup to change the password.
