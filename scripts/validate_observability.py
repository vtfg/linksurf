"""Validate collector syntax, every dashboard query, rules, and collector readiness."""
import json
from pathlib import Path
import subprocess
import tempfile
import time
from uuid import uuid4

import httpx

ROOT = Path(__file__).resolve().parents[1]
OBS = ROOT / 'observability'
ALLOY = 'grafana/alloy:v1.11.3'
PROMETHEUS = 'prom/prometheus:v3.5.0'


def docker(*args):
    return subprocess.check_output(['docker', *map(str, args)], text=True, stderr=subprocess.STDOUT).strip()


def main():
    print(docker('run', '--rm', '-v', f'{OBS}:/work:ro', ALLOY, 'validate', '/work/config.alloy'))
    print(docker('run', '--rm', '-v', f'{OBS}:/work:ro', '--entrypoint', '/bin/promtool', PROMETHEUS, 'check', 'rules', '/work/rules/linksurf.yml'))
    expressions = []
    for path in sorted((OBS / 'grafana').glob('*.json')):
        dashboard = json.loads(path.read_text())
        panels = list(dashboard['panels'])
        while panels:
            panel = panels.pop()
            panels.extend(panel.get('panels', []))
            for target in panel.get('targets', []):
                expression = target['expr'].replace('$__rate_interval', '1m').replace('$__range', '1h')
                for name in ('environment', 'component'):
                    expression = expression.replace('$' + name, '.*')
                expressions.append({'record': 'linksurf:validation_query_' + str(len(expressions)), 'expr': expression})
    with tempfile.TemporaryDirectory() as temporary:
        path = Path(temporary) / 'queries.json'
        path.write_text(json.dumps({'groups': [{'name': 'dashboards', 'rules': expressions}]}))
        print(docker('run', '--rm', '-v', f'{temporary}:/work:ro', '--entrypoint', '/bin/promtool', PROMETHEUS, 'check', 'rules', '/work/queries.json'))
    name = 'linksurf-alloy-check-' + uuid4().hex[:8]
    try:
        docker('run', '-d', '--rm', '--name', name, '-p', '127.0.0.1::12345',
               '-v', f'{OBS}:/work:ro', '-v', '/var/run/docker.sock:/var/run/docker.sock:ro',
               '-e', 'COMPOSE_PROJECT_NAME=linksurf-observability-validation', '-e', 'LINKSURF_ENVIRONMENT=test',
               '-e', 'GRAFANA_METRICS_URL=http://localhost:9999/api/prom/push',
               '-e', 'GRAFANA_LOGS_URL=http://localhost:9999/loki/api/v1/push',
               ALLOY,
               'run', '--server.http.listen-addr=0.0.0.0:12345', '--storage.path=/tmp/alloy', '/work/config.alloy')
        port = docker('port', name, '12345').split(':')[-1]
        deadline = time.monotonic() + 30
        with httpx.Client() as client:
            while time.monotonic() < deadline:
                try:
                    response = client.get(f'http://127.0.0.1:{port}/-/ready')
                    if response.status_code == 200:
                        break
                except httpx.HTTPError:
                    pass
                time.sleep(.2)
            else:
                raise AssertionError(docker('logs', name))
            response = client.get(f'http://127.0.0.1:{port}/metrics')
            response.raise_for_status()
            assert 'prometheus_remote_write_wal_storage_active_series' in response.text
        # Run the exact Compose healthcheck inside the pinned image.
        docker('exec', name, 'bash', '-ec', "exec 3<>/dev/tcp/localhost/12345; echo -e 'GET /-/ready HTTP/1.0\\r\\n\\r\\n' >&3; read -r status <&3; [[ $status == *'200 OK'* ]]")
        print(f'Validated {len(expressions)} dashboard queries, alert rules, Alloy readiness and Compose healthcheck.')
    finally:
        docker('rm', '-f', name)


if __name__ == '__main__':
    main()
