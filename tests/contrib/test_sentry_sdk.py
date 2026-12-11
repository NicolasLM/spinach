from datetime import datetime, timezone

import pytest
import sentry_sdk

from spinach.contrib.sentry_sdk_spinach import (
    SpinachIntegration, _job_started, _job_finished, _job_failed,
    _job_schedule_retry,
)
from spinach.job import Job


@pytest.fixture
def sentry():
    events = []
    transactions = []

    def before_send(event, hint):
        events.append(event)
        return None

    def before_send_transaction(event, hint):
        transactions.append(event)
        return None

    def init(send_retries=False, with_integration=True):
        integrations = (
            [SpinachIntegration(send_retries=send_retries)]
            if with_integration else []
        )
        sentry_sdk.init(
            dsn='https://public@sentry.invalid/1',
            integrations=integrations,
            default_integrations=False,
            enable_backpressure_handling=False,
            traces_sample_rate=1.0,
            before_send=before_send,
            before_send_transaction=before_send_transaction,
        )
        return events, transactions

    yield init

    sentry_sdk.init(dsn=None, default_integrations=False)


def make_job(task_name='task'):
    return Job(task_name, 'default', datetime.now(timezone.utc), 1)


def start_retry_scenario(job):
    _job_started('tests', job)
    try:
        raise RuntimeError('retry')
    except RuntimeError:
        _job_schedule_retry('tests', job)
    finally:
        _job_finished('tests', job)


def test_integration_defaults():
    assert SpinachIntegration.identifier == 'spinach'
    assert SpinachIntegration().send_retries is False
    assert SpinachIntegration(send_retries=True).send_retries is True


def test_job_success(sentry):
    events, transactions = sentry()

    job = make_job('success')
    _job_started('tests', job)
    _job_finished('tests', job)

    assert events == []
    [transaction] = transactions
    assert transaction['transaction'] == 'success'
    assert transaction['contexts']['trace']['op'] == 'task'
    assert transaction['extra']['task_name'] == 'success'
    assert transaction['extra']['task_args'] == []
    assert transaction['extra']['task_kwargs'] == {}


def test_job_failed(sentry):
    events, transactions = sentry()

    job = make_job('fail')
    _job_started('tests', job)
    try:
        raise RuntimeError('boom')
    except RuntimeError:
        _job_failed('tests', job)
    finally:
        _job_finished('tests', job)

    [event] = events
    assert event['extra']['task_name'] == 'fail'
    [exception] = event['exception']['values']
    assert exception['type'] == 'RuntimeError'
    assert exception['value'] == 'boom'

    [transaction] = transactions
    assert transaction['contexts']['trace']['status'] == 'internal_error'


def test_schedule_retry_sends_exception(sentry):
    events, _ = sentry(send_retries=True)

    job = make_job('retry')
    start_retry_scenario(job)

    [event] = events
    [exception] = event['exception']['values']
    assert exception['type'] == 'RuntimeError'
    assert exception['value'] == 'retry'


def test_schedule_retry_skips_by_default(sentry):
    events, _ = sentry(send_retries=False)

    job = make_job('retry')
    start_retry_scenario(job)

    assert events == []


def test_schedule_retry_without_integration(sentry):
    events, _ = sentry(with_integration=False)

    job = make_job('retry')
    start_retry_scenario(job)

    assert events == []
