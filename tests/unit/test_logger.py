import json
import sys

from linksurf.events import ComponentErrorEvent, ComponentFinishEvent
from linksurf.events.listeners import LoggingListener
from linksurf.logger import Logger


def test_interactive_terminal_uses_pretty_logs_and_tracebacks(monkeypatch, capsys):
    monkeypatch.setattr(Logger, '_instance', None)
    monkeypatch.setattr(sys.stdout, 'isatty', lambda: True)
    logger = Logger()
    logger.info('component.finish', component='Downloader')

    try:
        raise ValueError('diagnostic')
    except ValueError:
        logger.exception('component.error')

    output = capsys.readouterr().out
    assert '\x1b[' in output
    assert 'component.finish' in output
    assert 'Downloader' in output
    assert 'Traceback' in output
    assert 'ValueError' in output
    assert 'diagnostic' in output


def test_terminal_keeps_all_log_levels_and_error_stacktraces(monkeypatch, capsys):
    monkeypatch.setattr(Logger, '_instance', None)
    logger = Logger()
    logger.debug('debug.event')
    logger.info('info.event')
    logger.warning('warning.event')
    logger.error('error.event', data='x' * 9000)

    try:
        raise ValueError('diagnostic')
    except ValueError:
        logger.exception('exception.event')

    records = [json.loads(line) for line in capsys.readouterr().out.splitlines()]
    assert [record['level'] for record in records] == ['debug', 'info', 'warning', 'error', 'error']
    assert records[3]['data'] == 'x' * 9000
    assert 'ValueError: diagnostic' in records[4]['exception']



async def test_logging_listener_writes_routine_events_and_errors(monkeypatch, capsys):
    monkeypatch.setattr(Logger, '_instance', None)
    listener = LoggingListener()

    await listener.handle(ComponentFinishEvent(component='Frontier', correlation_id='c', url='https://example.com',
                                               duration_ms=1, retrying=False, retries=0))

    try:
        raise ValueError('failed')
    except ValueError as exception:
        await listener.handle(ComponentErrorEvent(component='Frontier', correlation_id='c', url='https://example.com',
                                                  error='failure', retriable=False, retrying=False, retries=0,
                                                  unexpected=True, exception=exception))

    records = [json.loads(line) for line in capsys.readouterr().out.splitlines()]
    assert [record['event'] for record in records] == ['component.finish', 'component.error']
    assert [record['level'] for record in records] == ['info', 'error']
    assert 'ValueError: failed' in records[1]['exception']
