import click
import contextlib
import flask

import spinach
from spinach import signals
from spinach.const import DEFAULT_WORKER_NUMBER, DEFAULT_QUEUE


class Spinach:
    def __init__(self, app=None):
        self.app = app
        if app is not None:
            self.init_app(app)

    def init_app(self, app):
        app.config.setdefault('SPINACH_BROKER', spinach.RedisBroker())
        app.config.setdefault('SPINACH_NAMESPACE', app.name)

        app.extensions['spinach'] = spinach.Engine(
            broker=app.config['SPINACH_BROKER'],
            namespace=app.config['SPINACH_NAMESPACE']
        )
        namespace = app.extensions['spinach'].namespace

        @app.cli.command(name='spinach', help='Run Spinach workers')
        @click.option('--stop-when-queue-empty', is_flag=True, default=False,
                      help='Stop workers once the queue is empty')
        @click.option('--queue', default=DEFAULT_QUEUE,
                      help='Queue to consume')
        @click.option('--threads', default=DEFAULT_WORKER_NUMBER,
                      help='Number of worker threads to launch')
        def spinach_run_workers(threads, queue, stop_when_queue_empty):
            self.spin.start_workers(
                number=threads,
                queue=queue,
                stop_when_queue_empty=stop_when_queue_empty
            )

        @signals.job_started.connect_via(namespace)
        def job_started(*args, job=None, **kwargs):
            if not flask.has_app_context():
                ctx = app.app_context()
                ctx.push()
                flask.g.spinach_ctx = ctx
            self.job_started(job)

        @signals.job_finished.connect_via(namespace)
        def job_finished(*args, job=None, **kwargs):
            self.job_finished(job)
            # AttributeError means we didn't create the context. Ignore.
            with contextlib.suppress(AttributeError):
                flask.g.spinach_ctx.pop()

        @signals.job_failed.connect_via(namespace)
        def job_failed(args, job=None, err=None, **kwargs):
            if not flask.has_app_context():  # pragma: nocover
                ctx = app.app_context()
                ctx.push()
                flask.g.spinach_ctx = ctx
            self.job_failed(job, err)

    @classmethod
    def job_started(cls, *args, job=None, **kwargs):
        """Callback for subclasses to receive job_started signals.

        There's no guarantee of ordering for Signal's callbacks,
        so use this callback instead to make sure the app context
        was pushed.
        """
        pass

    @classmethod
    def job_finished(cls, *args, job=None, **kwargs):
        """Callback for subclasses to receive job_finished signals.

        There's no guarantee of ordering for Signal's callbacks,
        so use this callback instead to make sure the app context
        was pushed.
        """
        pass

    @classmethod
    def job_failed(cls, *args, job=None, err=None, **kwargs):
        """Callback for subclasses to receive job_failed signals.

        There's no guarantee of ordering for Signal's callbacks,
        so use this callback instead to make sure the app context
        was pushed. If the signal is called as part of dead broker
        detection, you will need to use this as normal signals may
        not have been called with the app context pushed.
        """
        pass

    @property
    def spin(self):
        if self.app is not None:
            return self.app.extensions['spinach']

        try:
            return flask.current_app.extensions['spinach']
        except (AttributeError, TypeError, KeyError):
            raise RuntimeError('Spinach extension not initialized. '
                               'Did you forget to call init_app?')

    def register_tasks(self, app, tasks):
        try:
            app.extensions['spinach'].attach_tasks(tasks)
        except KeyError:
            raise RuntimeError('Spinach extension not initialized. '
                               'Did you forget to call init_app?')

    # Convenience access to common Engine attributes and methods

    @property
    def task(self):  # pragma: nocover
        return self.spin.task

    @property
    def execute(self):  # pragma: nocover
        return self.spin.execute

    @property
    def schedule(self):  # pragma: nocover
        return self.spin.schedule

    @property
    def schedule_at(self):  # pragma: nocover
        return self.spin.schedule_at

    @property
    def schedule_batch(self):  # pragma: nocover
        return self.spin.schedule_batch

    @property
    def join_transaction(self):  # pragma: nocover
        return self.spin.join_transaction
