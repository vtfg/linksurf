"""Read-only checks for the local metrics and error-log stack."""
import argparse
import json

import httpx


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('--url', default='http://localhost:3000')
    parser.add_argument('--workers', type=int, help='Expected number of running Linksurf workers')
    args = parser.parse_args()

    with httpx.Client(base_url=args.url, timeout=20) as client:
        def get(path, **params):
            response = client.get(path, params=params)
            response.raise_for_status()

            return response.json()

        health = get('/api/health')
        dashboards = get('/api/search', type='dash-db', tag='linksurf')
        sources = get('/api/datasources')
        assert {source['uid'] for source in sources} == {'linksurf-metrics', 'linksurf-logs'}

        def query(expression):
            result = get('/api/datasources/proxy/uid/linksurf-metrics/api/v1/query', query=expression)
            assert result['status'] == 'success'

            return result['data']['result']

        workers = query('sum(up{job="linksurf",environment="local"})')
        executions = query('sum by (component,outcome) (linksurf_component_executions_total{environment="local"})')
        logs = get('/api/datasources/proxy/uid/linksurf-logs/loki/api/v1/query_range',
                   query='{job="linksurf",environment="local",level="error"}', limit=5)
        report = {
            'grafana': health['database'],
            'dashboards': [dashboard['title'] for dashboard in dashboards],
            'workers_up': float(workers[0]['value'][1]) if workers else 0,
            'component_executions': [{**item['metric'], 'count': float(item['value'][1])} for item in executions],
            'error_log_streams': len(logs['data']['result']),
        }

        print(json.dumps(report, indent=2))

        assert {dashboard['uid'] for dashboard in dashboards} == {'linksurf'}, 'Expected the unified Linksurf dashboard'
        assert report['workers_up'] > 0, 'Wait for the next Alloy scrape or check worker logs'

        if args.workers is not None:
            assert report['workers_up'] == args.workers, 'Unexpected number of running workers'


if __name__ == '__main__':
    main()
