from types import ModuleType
from unittest.mock import Mock, patch

import django
import django.conf
import pytest
from django.apps import apps as django_app
from django.core.mail import send_mail
from django.core.mail.backends.console import EmailBackend
from django.core.management import call_command

from spinach import MemoryBroker

BACKGROUND = 'spinach.contrib.spinachd.mail.BackgroundEmailBackend'
CONSOLE = 'django.core.mail.backends.console.EmailBackend'


@pytest.fixture(scope='module', autouse=True)
def configure_django():
    config = dict(
        LOGGING_CONFIG=None,
        INSTALLED_APPS=('spinach.contrib.spinachd',),
        SPINACH_BROKER=MemoryBroker(),
    )
    if django.VERSION >= (6, 1):
        config['MAILERS'] = dict(
            default=dict(BACKEND=BACKGROUND),
            spinach=dict(BACKEND=CONSOLE)
        )
    else:
        config['EMAIL_BACKEND'] = BACKGROUND
        config['SPINACH_ACTUAL_EMAIL_BACKEND'] = CONSOLE
    django.conf.settings.configure(**config)
    django.setup()


# capsys fixture allows to capture stdout
def test_django_app(capsys):
    from spinach.contrib.spinachd import spin
    spin.schedule('spinachd:clear_expired_sessions')
    send_mail('Subject', 'Hello from email', 'sender@example.com',
              ['receiver@example.com'])

    call_command('spinach', '--stop-when-queue-empty')

    captured = capsys.readouterr()
    assert 'Hello from email' in captured.out


@pytest.mark.skipif(django.VERSION < (6, 1), reason='requires MAILERS')
def test_actual_connection_with_mailers():
    from spinach.contrib.spinachd import tasks

    connection = tasks._get_connection()
    assert isinstance(connection, EmailBackend)
    assert connection.alias == 'spinach'


@pytest.mark.skipif(django.VERSION >= (6, 1), reason='legacy configuration')
def test_actual_connection_without_mailers():
    from spinach.contrib.spinachd import tasks

    connection = tasks._get_connection()
    assert isinstance(connection, EmailBackend)


@patch("spinach.contrib.spinachd.apps.autodiscover_modules")
def test_ready_ignores_modules_without_tasks(autodiscover):
    from spinach.contrib.spinachd import apps

    autodiscover.return_value = [ModuleType('sans_tasks')]
    with patch.object(apps.spin, 'attach_tasks') as attach_tasks:
        django_app.get_app_config('spinachd').ready()

    attach_tasks.assert_not_called()


def test_autodiscover_modules_ignores_missing_module():
    from spinach.contrib.spinachd import apps

    assert apps.autodiscover_modules('does_not_exist') == []


@patch("spinach.contrib.spinachd.apps.importlib.import_module")
def test_autodiscover_modules_reraises_import_error(import_module):
    from spinach.contrib.spinachd import apps

    import_module.side_effect = ImportError('boom')
    with pytest.raises(ImportError, match='boom'):
        apps.autodiscover_modules('tasks')


@patch("spinach.contrib.spinachd.tasks.logger")
@patch("spinach.contrib.spinachd.tasks.import_module")
@patch("spinach.contrib.spinachd.tasks.apps")
def test_clear_expired_sessions_without_sessions(apps, import_module, logger):
    from spinach.contrib.spinachd import tasks

    apps.is_installed.return_value = False
    tasks.clear_expired_sessions()

    import_module.assert_not_called()
    logger.info.assert_called_once_with(
        'django.contrib.sessions not installed, not clearing expired sessions'
    )


@patch("spinach.contrib.spinachd.tasks.import_module")
@patch("spinach.contrib.spinachd.tasks.apps")
def test_clear_expired_sessions(apps, import_module):
    from spinach.contrib.spinachd import tasks

    engine = Mock()
    import_module.return_value = engine
    apps.is_installed.return_value = True
    tasks.clear_expired_sessions()

    engine.SessionStore.clear_expired.assert_called_once_with()


@patch("spinach.contrib.spinachd.tasks.logger")
@patch("spinach.contrib.spinachd.tasks.import_module")
@patch("spinach.contrib.spinachd.tasks.apps")
def test_clear_expired_sessions_not_implemented(apps, import_module, logger):
    from spinach.contrib.spinachd import tasks

    engine = Mock()
    engine.SessionStore.clear_expired.side_effect = NotImplementedError
    import_module.return_value = engine
    apps.is_installed.return_value = True

    tasks.clear_expired_sessions()

    engine.SessionStore.clear_expired.assert_called_once_with()
    logger.info.assert_called_once_with(
        "Session engine '%s' doesn't support clearing expired sessions",
        tasks.settings.SESSION_ENGINE,
    )
