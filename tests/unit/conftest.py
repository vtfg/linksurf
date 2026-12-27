import sys

import pytest

import linksurf.observability as obs


@pytest.fixture
def metrics(monkeypatch):
    registry = obs.Metrics()
    original = obs.metrics

    for module in list(sys.modules.values()):
        if getattr(module, '__name__', '').startswith('linksurf') and getattr(module, 'metrics', None) is original:
            monkeypatch.setattr(module, 'metrics', registry)

    return registry
