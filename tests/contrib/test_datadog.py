from unittest.mock import Mock, patch
import sys
import time

import pytest

from spinach import Engine, MemoryBroker, Tasks
from spinach.contrib.datadog import (
    register_datadog, register_datadog_if_module_patched,
)

ddtrace = pytest.importorskip('ddtrace')


@pytest.fixture
def spin():
    tasks = Tasks()

    @tasks.task(name='success')
    def success():
        return

    @tasks.task(name='fail')
    def fail():
        raise RuntimeError('failing task')

    @tasks.task(name='retry', max_retries=1)
    def retry():
        raise RuntimeError('retrying task')

    s = Engine(MemoryBroker(), namespace='tests-datadog')
    s.attach_tasks(tasks)
    s.start_workers(number=1, block=False)
    yield s
    s.stop_workers()


def test_datadog(spin):
    mock_tracer = Mock()
    mock_span = Mock()
    mock_tracer.current_root_span.return_value = mock_span

    register_datadog(tracer=mock_tracer, namespace=spin.namespace)

    spin.schedule('success')
    time.sleep(0.1)
    mock_tracer.trace.assert_called_once_with(
        'spinach.task', service='spinach', span_type='worker',
        resource='success'
    )
    mock_span.finish.assert_called_once_with()
    mock_span.set_traceback.assert_not_called()

    mock_tracer.trace.reset_mock()
    mock_span.reset_mock()
    spin.schedule('fail')
    time.sleep(0.1)
    mock_tracer.trace.assert_called_once_with(
        'spinach.task', service='spinach', span_type='worker',
        resource='fail'
    )
    mock_span.finish.assert_called_once_with()
    mock_span.set_traceback.assert_called_once_with()

    mock_span.reset_mock()
    spin.schedule('retry')
    time.sleep(0.1)
    mock_span.finish.assert_called_once_with()
    mock_span.set_traceback.assert_called_once_with()


def test_register_if_module_patched_without_ddtrace(monkeypatch):
    monkeypatch.setitem(sys.modules, 'ddtrace._monkey', None)
    assert register_datadog_if_module_patched('django') is False


def test_register_if_module_not_patched():
    with patch('ddtrace._monkey._get_patched_modules', return_value=()):
        assert register_datadog_if_module_patched('django') is False


def test_register_if_module_patched():
    with patch('ddtrace._monkey._get_patched_modules') as modules:
        modules.return_value = ('django',)
        with patch('spinach.contrib.datadog.register_datadog') as register:
            tracer = Mock()
            registered = register_datadog_if_module_patched(
                'django', tracer, service='service'
            )

            assert registered is True
            register.assert_called_once_with(tracer, service='service')
