"""Loading the user's Celery app."""

from __future__ import annotations

import sys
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


def task_options(app: Celery) -> dict[str, dict]:
    """Each task's delivery options, as the worker applies them, by task name.

    Sent to the supervisor (which never imports the app) in the hello. Values
    are read from the bound task, so ``task_*`` config, ``task_annotations``
    and ``@app.task(...)`` all count, as in Celery.
    """
    from celery.utils.time import rate

    disable_rate_limits = bool(app.conf.worker_disable_rate_limits)

    def ack_flag(task, name: str) -> bool:
        # 5.5+ splits acks_on_failure_or_timeout; 5.3 has only the latter.
        value = getattr(task, name, None)
        if value is None:
            value = getattr(task, "acks_on_failure_or_timeout", None)
        return True if value is None else bool(value)

    def seconds(value) -> float | None:
        return float(value) if value else None

    out = {}
    for name, task in app.tasks.items():
        per_second = None if disable_rate_limits else rate(task.rate_limit)
        out[name] = {
            "acks_late": bool(task.acks_late),
            "reject_on_worker_lost": bool(task.reject_on_worker_lost),
            "acks_on_failure": ack_flag(task, "acks_on_failure"),
            "acks_on_timeout": ack_flag(task, "acks_on_timeout"),
            "ignore_result": bool(task.ignore_result),
            "store_errors_even_if_ignored": bool(task.store_errors_even_if_ignored),
            "track_started": bool(task.track_started),
            "time_limit": seconds(task.time_limit),
            "soft_time_limit": seconds(task.soft_time_limit),
            "rate_limit": float(per_second) if per_second else None,
        }
    return out


def setup_logging(app: Celery, loglevel: str) -> None:
    """Task logging as ``celery worker -l LEVEL`` sets it up.

    Without it, ``get_task_logger(__name__).info(...)`` in a task goes
    nowhere. With ``worker_hijack_root_logger`` (the default) and a root
    logger nobody configured (no handlers, e.g. no Django ``LOGGING`` for
    it), log to stderr at ``loglevel`` in Celery's formats; the supervisor
    forwards children's stderr to its own log. Unlike Celery, a root logger
    or ``celery.task`` logger the app already configured is left alone.
    """
    import logging

    from celery.app.log import TaskFormatter

    if not app.conf.worker_hijack_root_logger:
        return
    root = logging.getLogger()
    if root.handlers:
        return
    level = logging.getLevelName(loglevel.upper())
    if not isinstance(level, int):
        level = logging.WARNING

    handler = logging.StreamHandler(sys.stderr)
    handler.setFormatter(logging.Formatter(app.conf.worker_log_format))
    root.addHandler(handler)
    root.setLevel(level)

    # Celery's task logger: its own handler and format (task name and id),
    # unless the app gave it a handler (Celery's `_is_configured`), which would
    # print every task log line twice.
    task_logger = logging.getLogger("celery.task")
    if any(not isinstance(h, logging.NullHandler) for h in task_logger.handlers):
        return
    task_handler = logging.StreamHandler(sys.stderr)
    task_handler.setFormatter(TaskFormatter(app.conf.worker_task_log_format))
    task_logger.addHandler(task_handler)
    task_logger.setLevel(level)
    task_logger.propagate = False
