from datetime import datetime, timedelta, timezone
import os
from unittest.mock import patch
import uuid

import pytest

from spinach import const
from spinach.brokers.memory import MemoryBroker
from spinach.brokers.redis import RedisBroker
from spinach.job import Job, JobStatus
from spinach.task import Task
from .conftest import get_now, set_now


def _postgres_broker():
    from spinach.brokers.postgres import PostgresBroker
    return PostgresBroker(
        os.environ['SPINACH_TEST_POSTGRES_DSN'],
        require_ssl=False,
    )


def _broker_params():
    params = [
        pytest.param(MemoryBroker, id='memory'),
        pytest.param(RedisBroker, id='redis'),
    ]
    if os.environ.get('SPINACH_TEST_POSTGRES_DSN'):
        params.append(pytest.param(_postgres_broker, id='postgres'))
    return params


@pytest.fixture(params=_broker_params())
def broker(request):
    broker = request.param()
    broker.namespace = 'tests'
    broker.must_stop_periodicity = 0.01
    broker.flush()
    broker.start()
    yield broker
    broker.stop()
    broker.flush()
    if hasattr(broker, 'close'):
        broker.close()


def test_normal_job(broker):
    job = Job('foo_task', 'foo_queue', datetime.now(timezone.utc), 0,
              task_args=(1, 2), task_kwargs={'foo': 'bar'})
    broker.enqueue_jobs([job])
    assert job.status == JobStatus.QUEUED

    job.status = JobStatus.RUNNING
    assert broker.get_jobs_from_queue('foo_queue', 5) == [job]
    assert broker.get_jobs_from_queue('foo_queue', 1) == []


def test_future_job(broker, patch_now):
    assert broker.next_future_job_delta is None
    assert broker.move_future_jobs() == 0

    job = Job('foo_task', 'foo_queue', get_now() + timedelta(minutes=10), 0,
              task_args=(1, 2), task_kwargs={'foo': 'bar'})

    broker.enqueue_jobs([job])
    assert job.status == JobStatus.WAITING
    assert broker.get_jobs_from_queue('foo_queue', 5) == []
    assert broker.next_future_job_delta == 600
    assert broker.move_future_jobs() == 0

    set_now(datetime(2017, 9, 2, 9, 00, 56, 482169))
    assert broker.next_future_job_delta == 0
    assert broker.move_future_jobs() == 1

    job.status = JobStatus.RUNNING
    assert broker.get_jobs_from_queue('foo_queue', 5) == [job]


def test_wait_for_events_no_future_job(broker):
    with patch.object(broker, '_something_happened') as mock_sh:
        mock_sh.wait.return_value = False
        broker.wait_for_event()
        mock_sh.wait.assert_called_once_with(
            timeout=const.WAIT_FOR_EVENT_MAX_SECONDS
        )
        mock_sh.clear.assert_not_called()

        mock_sh.wait.return_value = True
        broker.wait_for_event()
        mock_sh.clear.assert_called_once_with()


@pytest.mark.parametrize('delta,timeout', [
    (timedelta(weeks=10), const.WAIT_FOR_EVENT_MAX_SECONDS),
    (timedelta(seconds=5), 5)
])
def test_wait_for_events_with_future_job(broker, patch_now, delta, timeout):
    broker.enqueue_jobs(
        [Job('foo_task', 'foo_queue', get_now() + delta, 0)]
    )
    with patch.object(broker, '_something_happened') as mock_sh:
        broker.wait_for_event()
        mock_sh.wait.assert_called_once_with(timeout=timeout)


def test_flush(broker):
    broker.enqueue_jobs([
        Job('t1', 'q1', get_now(), 0),
        Job('t2', 'q2', get_now() + timedelta(seconds=10), 0)
    ])
    broker.flush()
    assert broker.get_jobs_from_queue('q1', 1) == []
    assert broker.next_future_job_delta is None


def test_enqueue_jobs_from_dead_broker(broker):
    # Marking a broker that doesn't exist as dead
    broker_id = uuid.UUID('62664577-cf89-4f6a-ab16-4e20ec8fe4c2')
    assert broker.enqueue_jobs_from_dead_broker(broker_id) == (0, [])


def test_get_broker_info(broker):
    info = broker._get_broker_info()
    assert 'id' in info
    assert 'name' in info
    assert 'started_at' in info
    assert 'last_seen_at' in info
    assert info['namespace'] == broker.namespace


def test_get_all_brokers(broker):
    broker.move_future_jobs()  # Manually trigger registration
    all_brokers = broker.get_all_brokers()
    assert len(all_brokers) == 1
    assert isinstance(all_brokers, list)
    assert isinstance(all_brokers[0], dict)


def test_repr(broker):
    assert broker.__class__.__name__ in repr(broker)
    assert str(broker._id) in repr(broker)


def test_no_periodic_tasks(broker):
    broker.register_periodic_tasks([])
    assert broker.inspect_periodic_tasks() == []


def test_next_future_periodic_delta_no_tasks(broker):
    broker.register_periodic_tasks([])
    assert broker.next_future_periodic_delta is None


def test_next_future_periodic_delta_future_task(broker, patch_now):
    broker.register_periodic_tasks([
        Task(print, 'foo', 'q1', 0, timedelta(seconds=60))
    ])
    delta = broker.next_future_periodic_delta
    assert 59 < delta <= 61


def test_next_future_periodic_delta_overdue_task(broker, patch_now):
    broker.register_periodic_tasks([
        Task(print, 'foo', 'q1', 0, timedelta(seconds=10))
    ])
    # NOTE(nic): patch out all the various means of getting `now` between
    #  the various brokers.  The fact that each broker has a bespoke means
    #  of figuring this out will remain unremarked upon for now.
    set_now(get_now() + timedelta(seconds=20))
    with patch("time.monotonic", return_value=0xFFFFFFFF):
        assert broker.next_future_periodic_delta == 0


def test_periodic_tasks(broker):
    tasks = [
        Task(print, 'foo', 'q1', 0, timedelta(seconds=5)),
        Task(print, 'bar', 'q1', 0, timedelta(seconds=10))
    ]
    broker.register_periodic_tasks(tasks)

    r = broker.inspect_periodic_tasks()
    assert r[0][1] == 'foo'
    assert r[1][1] == 'bar'
    assert r[0][0] == r[1][0] - 5


@pytest.fixture(params=tuple(range(1, 12)))
def periodicity(request):
    value = request.param
    yield value


def test_periodic_tasks_with_snap_values(broker, patch_now, periodicity):
    set_now(datetime(2025, 4, 15, 0, 26, 21, 193337))
    next_p = periodicity * 2
    tasks = [
        Task(print, 'foo', 'q1', 0, timedelta(hours=periodicity),
             timedelta(minutes=15)),
        Task(print, 'bar', 'q1', 0, timedelta(hours=next_p),
             timedelta(minutes=15, seconds=5)),
    ]
    broker.register_periodic_tasks(tasks)
    r = broker.inspect_periodic_tasks()
    assert r[0][1] == 'foo'
    assert r[1][1] == 'bar'
    assert r[0][0] == r[1][0] - (3600 * periodicity) - 5


def test_periodic_tasks_with_snap_values_roll(broker, patch_now, periodicity):
    set_now(datetime(2025, 4, 17, 23, 51, 21, 288362))
    next_p = periodicity * 2
    tasks = [
        Task(print, 'foo', 'q1', 0, timedelta(hours=periodicity),
             timedelta(minutes=15)),
        Task(print, 'bar', 'q1', 0, timedelta(hours=next_p),
             timedelta(minutes=15, seconds=5)),
    ]
    broker.register_periodic_tasks(tasks)
    r = broker.inspect_periodic_tasks()
    assert r[0][1] == 'foo'
    assert r[1][1] == 'bar'
    assert r[0][0] == r[1][0] - (3600 * periodicity) - 5


def test_periodic_tasks_with_snap_zero_is_noop(broker):
    tasks = [
        Task(print, 'foo', 'q1', 0, timedelta(seconds=5), timedelta(0)),
        Task(print, 'bar', 'q1', 0, timedelta(seconds=10), timedelta(0))
    ]
    broker.register_periodic_tasks(tasks)

    r = broker.inspect_periodic_tasks()
    assert r[0][1] == 'foo'
    assert r[1][1] == 'bar'
    assert r[0][0] == r[1][0] - 5


def test_periodic_tasks_with_snap_seconds_invalid_values():
    with pytest.raises(ValueError, match="periodicity must be set"):
        Task(print, 'foo', 'q1', 0, None, timedelta(minutes=15))
    with pytest.raises(ValueError, match="must be < periodicity"):
        Task(print, 'foo', 'q1', 0, timedelta(minutes=5),
             timedelta(minutes=15))
    with pytest.raises(ValueError, match="must be <= 12 hours"):
        Task(print, 'foo', 'q1', 0, timedelta(hours=13), timedelta(hours=13))
