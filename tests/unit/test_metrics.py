import asyncio

import pytest
from prometheus_client import generate_latest

import linksurf.observability as obs


@pytest.mark.parametrize('outcome', list(obs.Outcome))
def test_outcome_and_exactly_one_measurement(metrics, outcome):
    labels = {'component': 'Frontier'}

    with obs.observe('Frontier') as operation:
        assert metrics.registry.get_sample_value('linksurf_component_in_flight', labels) == 1
        operation.set_outcome(outcome)

    assert metrics.registry.get_sample_value('linksurf_component_executions_total', {**labels, 'outcome': outcome}) == 1
    assert metrics.registry.get_sample_value('linksurf_component_executions_duration_seconds_count', {
        **labels, 'resource': 'page',
    }) == 1
    assert metrics.registry.get_sample_value('linksurf_component_in_flight', labels) == 0
    assert 'linksurf_service_' not in generate_latest(metrics.registry).decode()



def test_errors_keep_the_original_exception_and_override_normal_outcomes(metrics):
    exception = ValueError('original')

    with pytest.raises(ValueError) as caught:
        with obs.observe('Parser') as operation:
            operation.set_outcome(obs.Outcome.REJECTED)
            raise exception

    assert caught.value is exception
    assert operation.outcome == obs.Outcome.ERROR

    with obs.observe('Parser') as operation:
        operation.set_outcome(obs.Outcome.ERROR)
        operation.set_outcome(obs.Outcome.SUCCESS)

    assert operation.outcome == obs.Outcome.ERROR
    assert metrics.registry.get_sample_value('linksurf_component_executions_total', {'component': 'Parser', 'outcome': 'error'}) == 2



async def test_cancellation_balances_gauges_and_restores_context(metrics):
    with pytest.raises(asyncio.CancelledError):
        with obs.observe('Downloader') as operation:
            operation.set_outcome(obs.Outcome.ERROR)
            raise asyncio.CancelledError()

    assert operation.outcome == obs.Outcome.CANCELLED
    assert obs.current_observation() is None
    assert metrics.registry.get_sample_value('linksurf_component_in_flight', {'component': 'Downloader'}) == 0



async def test_concurrent_component_outcomes_are_isolated(metrics):
    async def worker(component, outcome):
        with obs.observe(component) as attempt:
            await asyncio.sleep(0)
            assert obs.current_observation() is attempt
            attempt.set_outcome(outcome)

    await asyncio.gather(worker('Frontier', obs.Outcome.REJECTED), worker('Parser', obs.Outcome.SUCCESS))

    for component, outcome in (('Frontier', 'rejected'), ('Parser', 'success')):
        labels = {'component': component, 'outcome': outcome}
        assert metrics.registry.get_sample_value('linksurf_component_executions_total', labels) == 1

    assert obs.current_observation() is None
    assert 'linksurf_executor_results_total{' not in generate_latest(metrics.registry).decode()


@pytest.mark.parametrize('failure,outcome', [(None, 'success'), (ValueError('failed'), 'error'),
                                           (asyncio.CancelledError(), 'cancelled')])
def test_storage_writes_keep_failures_and_measure_once(metrics, failure, outcome):
    if failure is None:
        with obs.observe_write('MongoDatabase', 'update_crawl'):
            pass
    else:
        with pytest.raises(type(failure)) as caught:
            with obs.observe_write('MongoDatabase', 'update_crawl'):
                raise failure

        assert caught.value is failure

    labels = {'service': 'MongoDatabase', 'operation': 'update_crawl'}
    assert metrics.registry.get_sample_value('linksurf_storage_writes_total', {**labels, 'outcome': outcome}) == 1
    assert metrics.registry.get_sample_value('linksurf_storage_writes_duration_seconds_count', labels) == 1

    for other in {'success', 'error', 'cancelled'} - {outcome}:
        assert metrics.registry.get_sample_value('linksurf_storage_writes_total', {**labels, 'outcome': other}) == 0


def test_crawl_outcomes_and_pipeline_stages_start_at_zero(metrics):
    for outcome in ('skipped', 'redirected', 'errored', 'succeeded'):
        for resource in ('page', 'sitemap'):
            assert metrics.registry.get_sample_value('linksurf_crawl_completions_total', {
                'outcome': outcome, 'resource': resource,
            }) == 0

    for stage in ('discovered', 'admitted', 'downloaded', 'parsed', 'stored'):
        assert metrics.registry.get_sample_value('linksurf_pipeline_urls_total', {'stage': stage}) == 0
