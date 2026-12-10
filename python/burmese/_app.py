"""Loading the user's Celery app."""

from __future__ import annotations

from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from celery import Celery


def load_app(spec: str) -> Celery:
    """Load and finalize the Celery app named by ``spec`` (as ``celery -A`` does).

    Importing the default modules fires Celery's Django fixup, which runs
    ``django.setup()`` before the task modules are imported.
    """
    from celery._state import _set_task_join_will_block
    from celery.app.trace import _install_stack_protection
    from celery.app.utils import find_app

    # Worker-process semantics, as a Celery worker sets them up. Both are
    # idempotent and harmless in a process that only reads config.
    # - setup_worker_optimizations: a task class whose __call__ calls super()
    #   must not push a second, empty request over the one the runner pushed.
    _install_stack_protection()
    # - prefork's process_initializer: tasks that publish (delay, retry) must not
    #   subscribe to result channels, and result.get() inside a task raises.
    #   Without this, Celery 5.3 can deadlock in AsyncResult.__del__ mid-subscribe.
    _set_task_join_will_block(True)
    app = find_app(spec)
    app.set_current()
    app.loader.import_default_modules()
    app.tasks  # noqa: B018 - accessing the registry finalizes the app
    return app
