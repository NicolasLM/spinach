import copy
from datetime import datetime, timedelta
from unittest import mock

import pytest

from spinach.task import (Task, Tasks, Batch, RetryException)
from spinach import const, exc

from .conftest import get_now, set_now


@pytest.fixture
def task():
    return Task(print, 'write_to_stdout', 'foo_queue', 0, None, None)


def test_task(task):
    assert task.func is print
    assert task.name == 'write_to_stdout'
    assert task.queue == 'foo_queue'
    assert task.max_retries == 0
    assert task.periodicity is None

    assert 'print' in repr(task)
    assert 'write_to_stdout' in repr(task)
    assert 'foo_queue' in repr(task)
    assert '0' in repr(task)


def test_task_eq(task):
    assert task == task
    assert task != print

    task_2 = copy.deepcopy(task)
    task_2.name = 'read_from_stdout'
    assert task != task_2


def test_task_repr(task):
    task_repr = repr(task)
    expected = 'Task({}, {}, {}, {}, {}, {}, {})'.format(
        task.func, task.name, task.queue, task.max_retries,
        task.periodicity, task.periodicity_start, task.max_concurrency,
    )
    assert task_repr == expected


def test_tasks_add(task):
    tasks = Tasks()
    tasks.add(print, 'write_to_stdout', queue='foo_queue')
    assert tasks.tasks == {
        'write_to_stdout': task
    }

    with pytest.raises(ValueError):
        tasks.add(print, 'write_to_stdout', queue='bar_queue')
    with pytest.raises(ValueError):
        tasks.add(print, queue='bar_queue')
    with pytest.raises(ValueError):
        tasks.add(print, name='internal', queue='_internal_queue')
    assert tasks.tasks == {
        'write_to_stdout': task
    }


def test_task_serialize(task):
    expected = (
        '{"max_concurrency": -1, "max_retries": 0, '
        '"name": "write_to_stdout", "periodicity": null, '
        '"periodicity_start": 0, "queue": "foo_queue"}'
    )
    assert task.serialize() == expected

    task.periodicity = timedelta(minutes=5)
    expected = (
        '{"max_concurrency": -1, "max_retries": 0, '
        '"name": "write_to_stdout", "periodicity": 300, '
        '"periodicity_start": 0, "queue": "foo_queue"}'
    )
    assert task.serialize() == expected


def test_tasks_queues_and_max_retries():
    # Constant default
    tasks = Tasks()
    tasks.add(print, 'write_to_stdout')
    assert tasks.tasks['write_to_stdout'].queue == const.DEFAULT_QUEUE
    assert (tasks.tasks['write_to_stdout'].max_retries ==
            const.DEFAULT_MAX_RETRIES)

    # Tasks has a default
    tasks = Tasks(queue='tasks_default', max_retries=10)
    tasks.add(print, 'write_to_stdout')
    assert tasks.tasks['write_to_stdout'].queue == 'tasks_default'
    assert tasks.tasks['write_to_stdout'].max_retries == 10

    # Task added with an explicit value
    tasks = Tasks(queue='tasks_default', max_retries=10)
    tasks.add(print, 'write_to_stdout', queue='task_queue', max_retries=20)
    assert tasks.tasks['write_to_stdout'].queue == 'task_queue'
    assert tasks.tasks['write_to_stdout'].max_retries == 20


def test_tasks_decorator():

    tasks = Tasks(queue='tasks_queue')

    @tasks.task(name='foo')
    def foo():
        pass

    @tasks.task(name='bar', queue='task_queue', max_retries=20)
    def bar():
        pass

    assert 'foo' in str(tasks.tasks['foo'].func)
    assert foo.task_name == 'foo'
    assert tasks.tasks['foo'].name == 'foo'
    assert tasks.tasks['foo'].queue == 'tasks_queue'
    assert tasks.tasks['foo'].max_retries == const.DEFAULT_MAX_RETRIES

    assert 'bar' in str(tasks.tasks['bar'].func)
    assert bar.task_name == 'bar'
    assert tasks.tasks['bar'].name == 'bar'
    assert tasks.tasks['bar'].queue == 'task_queue'
    assert tasks.tasks['bar'].max_retries == 20


def test_task_function_can_be_called():

    tasks = Tasks()

    @tasks.task(name='foo')
    def foo(a, b=2):
        return a + b

    assert foo(40) == 42
    assert foo(40, 3) == 43


def test_tasks_update():
    tasks_1, tasks_2 = Tasks(), Tasks()

    tasks_1.add(print, 'write_to_stdout', queue='foo_queue')
    tasks_2.update(tasks_1)
    assert tasks_1.tasks == tasks_2.tasks

    tasks_2.add(print, 'bar')
    assert tasks_1.tasks != tasks_2.tasks


def test_tasks_names():
    tasks = Tasks()
    assert tasks.names == []
    tasks.add(print, 'foo')
    tasks.add(print, 'bar')
    assert sorted(tasks.names) == ['bar', 'foo']


def test_tasks_get_by_name():
    tasks = Tasks()
    tasks.add(print, 'foo')

    r = tasks.get('foo')
    assert isinstance(r, Task)
    assert r.name == 'foo'
    assert r.func == print


def test_tasks_get_by_function():
    tasks = Tasks()

    @tasks.task(name='foo')
    def foo():
        pass

    r = tasks.get(foo)
    assert isinstance(r, Task)
    assert r.name == 'foo'
    assert r.func == foo


def test_tasks_get_by_task_object(task):
    tasks = Tasks()
    tasks._tasks[task.name] = task

    r = tasks.get(task)
    assert isinstance(r, Task)
    assert r.name == task.name
    assert r.func == task.func


def test_tasks_get_by_unknown_or_wrong_object():
    tasks = Tasks()
    with pytest.raises(exc.UnknownTask):
        tasks.get('foo')
    with pytest.raises(exc.UnknownTask):
        tasks.get(None)
    with pytest.raises(exc.UnknownTask):
        tasks.get(object())
    with pytest.raises(exc.UnknownTask):
        tasks.get(b'foo')
    with pytest.raises(exc.UnknownTask):
        tasks.get(RuntimeError)


def test_tasks_scheduling(task):
    tasks = Tasks()
    tasks.add(print, 'write_to_stdout', queue='foo_queue')
    batch = Batch()

    with pytest.raises(RuntimeError):
        tasks.schedule('write_to_stdout')
    with pytest.raises(RuntimeError):
        tasks.schedule_at('write_to_stdout', get_now())
    with pytest.raises(RuntimeError):
        tasks.schedule_batch(batch)

    spin = mock.Mock()
    job = mock.sentinel
    spin.schedule.return_value = job
    spin.schedule_at.return_value = job
    spin.schedule_batch.return_value = job
    tasks._spin = spin

    retjob = tasks.schedule('write_to_stdout')
    spin.schedule.assert_called_once_with('write_to_stdout')
    assert retjob == job

    retjob = tasks.schedule_at('write_to_stdout', get_now())
    spin.schedule_at.assert_called_once_with('write_to_stdout', get_now())
    assert retjob == job

    tasks.schedule_batch(batch)
    spin.schedule_batch.assert_called_once_with(batch)


def test_retry_exception():
    r = RetryException('Foo')
    assert str(r) == 'Foo'
    assert r.at is None

    r = RetryException('Bar', get_now())
    assert str(r) == 'Bar'
    assert r.at is get_now()


def test_batch(patch_now):
    now = get_now()
    batch = Batch()
    batch.schedule('foo_task', 1, 2)
    batch.schedule_at('bar_task', now, three=True)

    assert batch.jobs_to_create == [
        ('foo_task', now, (1, 2), {}),
        ('bar_task', now, (), {'three': True})
    ]


def test_task_raises_for_concurrency_without_idempotency():
    with pytest.raises(ValueError) as e:
        task = Task(
            print, 'foo', 'foo_queue', max_retries=None,
            periodicity=None, max_concurrency=1
        )
    assert "max_retries must be set if max_concurrency is set" in str(e)
    with pytest.raises(ValueError) as e:
        task = Task(
            print, 'foo', 'foo_queue', max_retries=0,
            periodicity=None, max_concurrency=1
        )
    assert "max_retries must be set if max_concurrency is set" in str(e)


def test_task_raises_if_max_concurrency_less_than_one():
    with pytest.raises(ValueError) as e:
        task = Task(
            print, 'foo', 'foo_queue', max_retries=1,
            periodicity=None, max_concurrency=0
        )
    assert "max_concurrency must be greater than zero" in str(e)


def test_periodicity_start_snaps_to_hours(patch_now):
    set_now(datetime(2026, 12, 9, 11, 36, 21))
    task = Task(
        print, 'foo', 'foo_queue', max_retries=0,
        periodicity=timedelta(hours=2),
        periodicity_start=timedelta(hours=1),
    )
    assert task.periodicity_start == 1419


def test_periodicity_start_snaps_to_seconds(patch_now):
    set_now(datetime(2026, 12, 9, 11, 36, 21))
    task = Task(
        print, 'foo', 'foo_queue', max_retries=0,
        periodicity=timedelta(minutes=1),
        periodicity_start=timedelta(seconds=30),
    )
    assert task.periodicity_start == 9
