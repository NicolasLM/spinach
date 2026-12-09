import copy
from datetime import datetime, timedelta, timezone
from unittest.mock import patch

import pytest

from spinach import RetryException, AbortException
from spinach.job import Job, JobStatus, advance_job_status
from spinach.exc import InvalidJobSignatureError

from .conftest import get_now, set_now


@pytest.fixture
def job(patch_now):
    job = Job('foo_task', 'foo_queue', get_now(), 5,
              task_args=(1, 2), task_kwargs={'foo': 'bar'})
    return job


def test_serialization(job):
    job.status = JobStatus.QUEUED
    job.retries = 2
    job_json = job.serialize()
    assert Job.deserialize(job_json) == job


def test_at_timestamp(job):
    assert job.at_timestamp == 1504342257


def test_should_start(job):
    # Exact moment job should start
    assert job.should_start

    # A bit later
    set_now(get_now() + timedelta(minutes=1))
    assert job.should_start

    # A bit earlier
    set_now(get_now() - timedelta(minutes=2))
    assert not job.should_start


def test_should_retry(job):
    job.max_retries = 0
    job.retries = 0
    assert not job.should_retry

    job.max_retries = 10
    job.retries = 0
    assert job.should_retry

    job.max_retries = float('+inf')
    job.retries = 93593956
    assert job.should_retry

    job.max_retries = 10
    job.retries = 10
    assert not job.should_retry


def test_repr(job):
    assert str(job.id) in repr(job)
    assert job.task_name in repr(job)
    assert 'NOT_SET' in repr(job)


def test_task_func(job):
    assert job.task_func is None
    job.task_func = print
    assert job.task_func is print


def test_eq(job):
    assert job == job
    assert job != print

    job_2 = copy.deepcopy(job)
    job_2.task_name = 'bar_task'
    assert job != job_2


def test_at_timezone_naive():
    now_naive = datetime.now(timezone.utc).replace(tzinfo=None)
    job = Job('foo_task', 'foo_queue', now_naive, 5,
              task_args=(1, 2), task_kwargs={'foo': 'bar'})
    assert job.at.tzinfo is timezone.utc


def test_advance_job_status(job):
    now = job.at
    job.max_retries = 0

    job.status = JobStatus.RUNNING
    advance_job_status('namespace', job, 1.0, None)
    assert job.status is JobStatus.SUCCEEDED

    job.status = JobStatus.RUNNING
    advance_job_status('namespace', job, 1.0, RuntimeError('Error'))
    assert job.status is JobStatus.FAILED

    job.status = JobStatus.RUNNING
    job.max_retries = 10
    advance_job_status('namespace', job, 1.0, RuntimeError('Error'))
    assert job.status is JobStatus.NOT_SET
    assert job.at > now

    job.status = JobStatus.RUNNING
    job.max_retries = 10
    advance_job_status('namespace', job, 1.0,
                       RetryException('Must retry', at=now))
    assert job.status is JobStatus.NOT_SET
    assert job.at == now

    job.status = JobStatus.RUNNING
    job.max_retries = 0
    advance_job_status('namespace', job, 1.0,
                       RetryException('Must retry', at=now))
    assert job.status is JobStatus.FAILED

    # The job should have retried twice due to previous tests, ensure that
    # an AbortException tops off the retry counter
    job.status = JobStatus.RUNNING
    job.max_retries = 10
    assert job.retries == 2
    advance_job_status('namespace', job, 1.0, AbortException('kaboom'))
    assert job.retries == 10
    assert job.status is JobStatus.FAILED


def test_check_signature(job):
    def compatible_func(a, b, foo=None):
        pass

    def incompatible_func(a, bar=None):
        pass

    job.task_func = compatible_func
    assert job.check_signature() is None

    job.task_func = incompatible_func
    with pytest.raises(InvalidJobSignatureError):
        job.check_signature()

    # non-callables should raise
    job.task_func = None
    with pytest.raises(ValueError):
        job.check_signature()

    # non-inspectables should throw up their hands and hope for the best
    with patch('spinach.job.logger') as logger:
        with patch('inspect.signature', side_effect=ValueError):
            job.task_func = dict
            job.check_signature()
            logger.info.assert_called_once_with(
                'Cannot verify job signature, assuming it is correct'
            )
