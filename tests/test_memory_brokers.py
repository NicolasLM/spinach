from datetime import datetime, timedelta, timezone
from unittest.mock import patch

import pytest

from spinach.brokers.memory import MemoryBroker
from spinach.job import Job, JobStatus
from spinach.task import Task

from .conftest import set_now


@pytest.fixture
def broker():
    broker = MemoryBroker()
    broker.namespace = 'tests'
    broker.start()
    yield broker
    broker.stop()


def test_namespace():
    broker = MemoryBroker()

    with pytest.raises(RuntimeError):
        assert broker.namespace

    broker.namespace = 'tests'
    assert broker.namespace == 'tests'
    assert broker._to_namespaced('bar') == 'tests/bar'

    with pytest.raises(RuntimeError):
        broker.namespace = 'foo'


def test_get_queues(broker):
    assert broker._queues == {}

    queue = broker._get_queue('bar')
    assert broker._queues == {
        'tests/bar': queue
    }

    assert broker._get_queue('bar') is queue


def test_get_jobs_from_queue_limits_concurrency(broker):
    task = Task(print, 'foo', 'q1', 10, None, max_concurrency=1)
    broker.set_concurrency_keys([task])
    job1 = Job('foo', 'q1', datetime.now(timezone.utc), 10)
    job2 = Job('foo', 'q1', datetime.now(timezone.utc), 10)
    broker.enqueue_jobs([job1, job2])

    # Try to get one more than it allows.
    jobs = broker.get_jobs_from_queue('q1', 2)
    assert len(jobs) == 1


def test_get_jobs_from_queue_re_adds_jobs_if_over_limit(broker):
    task = Task(print, 'foo', 'q1', 10, None, max_concurrency=1)
    broker.set_concurrency_keys([task])
    job1 = Job('foo', 'q1', datetime.now(timezone.utc), 10)
    job2 = Job('foo', 'q1', datetime.now(timezone.utc), 10)
    broker.enqueue_jobs([job1, job2])

    # Try to get one more than it allows.
    [running_job] = broker.get_jobs_from_queue('q1', 2)

    # Pop what's left in the broker's Queue and inspect it.
    job_json_string = broker._get_queue('q1').get(block=False)
    queued_job = Job.deserialize(job_json_string)
    assert queued_job != running_job


def test_decrements_concurrency_count_when_job_ends(broker):
    task = Task(print, 'foo', 'q1', 10, None, max_concurrency=1)
    broker.set_concurrency_keys([task])
    job1 = Job('foo', 'q1', datetime.now(timezone.utc), 10)
    job2 = Job('foo', 'q1', datetime.now(timezone.utc), 10)
    broker.enqueue_jobs([job1, job2])

    # Start the first job.
    running_jobs = broker.get_jobs_from_queue('q1', 2)
    assert 1 == len(running_jobs)

    # No more can start.
    assert 0 == len(broker.get_jobs_from_queue('q1', 2))

    # Complete the first job.
    broker.remove_job_from_running(running_jobs[0])

    # Start second job now first has finished.
    assert 1 == len(broker.get_jobs_from_queue('q1', 2))


def test_enqueue_jobs_from_failure_decrements_concurrency(broker):
    task = Task(print, 'foo', 'q1', 10, None, max_concurrency=1)
    broker.set_concurrency_keys([task])
    job = Job('foo', 'q1', datetime.now(timezone.utc), 10)
    broker.enqueue_jobs([job])

    [running_job] = broker.get_jobs_from_queue('q1', 1)
    assert broker._cur_concurrency_keys['foo'] == 1

    # A failed job is re-enqueued, so it no longer counts as running.
    broker.enqueue_jobs([running_job], from_failure=True)
    assert broker._cur_concurrency_keys['foo'] == 0


def test_periodic_task_is_reenqueued_when_run(broker, patch_now):
    set_now(datetime(2017, 9, 2, 8, 50, 56, tzinfo=timezone.utc))
    task = Task(print, 'foo', 'q1', 0, timedelta(seconds=5))
    broker.register_periodic_tasks([task])

    due = int(broker._scheduler.queue[0].time)
    with patch.object(broker._scheduler, 'timefunc', return_value=due + 1):
        broker.move_future_jobs()

    # The callback enqueued a runnable job for the right task/queue.
    [job] = broker.get_jobs_from_queue('q1', 1)
    assert job.task_name == 'foo'
    assert job.queue == 'q1'
    assert job.status == JobStatus.RUNNING

    # ...and re-armed the same task for its next period.
    [(next_at, next_name)] = broker.inspect_periodic_tasks()
    assert next_name == 'foo'
    assert next_at == (due + 1) + 5
