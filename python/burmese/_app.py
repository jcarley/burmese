"""Loading the user's app: a ``burmese.Celery`` or a ``celery.Celery``."""

from __future__ import annotations

import importlib
import sys
from types import ModuleType
from typing import Any

from burmese._compat import for_app, is_burmese_app, is_celery_app


def _is_app(obj: Any) -> bool:
    return is_burmese_app(obj) or is_celery_app(obj)


def find_app(spec: str) -> Any:
    """The app ``spec`` names, by ``celery -A``'s rules (Celery's ``find_app``):
    ``module:attr``, ``module.attr``, or a module whose ``app`` / ``celery``
    attribute, or only app, is it, else its ``celery`` submodule's app."""
    if ":" in spec:
        module, _, attr = spec.partition(":")
        obj: Any = importlib.import_module(module)
        for part in attr.split("."):
            obj = getattr(obj, part)
        return obj
    try:
        found: Any = importlib.import_module(spec)
    except ModuleNotFoundError as e:
        module, _, attr = spec.rpartition(".")
        if not module or e.name != spec:
            raise
        found = getattr(importlib.import_module(module), attr)
    if _is_app(found):
        return found
    app = _app_in_module(found)
    if app is None:
        raise AttributeError(f"Module {spec!r} has no Burmese or Celery app")
    return app


def _app_in_module(module: ModuleType) -> Any:
    for name in ("app", "celery"):
        obj = getattr(module, name, None)
        if _is_app(obj):
            return obj
        if isinstance(obj, ModuleType):
            found = _app_in_module(obj)
            if found is not None:
                return found
    for obj in vars(module).values():
        if _is_app(obj):
            return obj
    try:
        sub = importlib.import_module(f"{module.__name__}.celery")
    except ModuleNotFoundError:
        return None
    return _app_in_module(sub) if sub is not module else None


def load_app(spec: str) -> Any:
    """Load and finalize the app named by ``spec`` (as ``celery -A`` does).

    A Django project is set up before its task modules are imported (Celery's
    Django fixup does it for Celery apps; ``burmese.Celery.finalize`` for ours).
    """
    from burmese import _state

    # Worker-process semantics: tasks that publish must not subscribe to
    # result channels, and result.get() inside a task raises.
    _state._set_task_join_will_block(True)
    app = find_app(spec)
    c = for_app(app)
    # Celery's: setup_worker_optimizations (a task class whose __call__ calls
    # super() must not push a second, empty request over the runner's) and
    # prefork's task_join_will_block. Celery 5.3 can otherwise deadlock in
    # AsyncResult.__del__ mid-subscribe.
    c.install_stack_protection()
    c.set_join_will_block(True)
    app.set_current()
    app.loader.import_default_modules()
    app.tasks  # noqa: B018 - accessing the registry finalizes the app
    return app


def rate(r: Any) -> float:
    """Tasks per second from a rate limit (``"10/s"``, ``"6/m"``, ``"1/h"``, a number);
    Celery's ``celery.utils.time.rate``."""
    if not r:
        return 0
    if isinstance(r, str):
        ops, _, modifier = r.partition("/")
        per = {"s": 1, "m": 60, "h": 3600}[modifier or "s"]
        return float(ops) / per or 0
    return r or 0


def task_options(app: Any) -> dict[str, dict]:
    """Each task's delivery options, as the worker applies them, by task name.

    Sent to the supervisor (which never imports the app) in the hello. Values
    are read from the bound task, so ``task_*`` config, ``task_annotations``
    and ``@app.task(...)`` all count, as in Celery.
    """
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


def setup_logging(app: Any, loglevel: str) -> None:
    """Task logging as ``celery worker -l LEVEL`` sets it up.

    Without it, ``get_task_logger(__name__).info(...)`` in a task goes
    nowhere. With ``worker_hijack_root_logger`` (the default) and a root
    logger nobody configured (no handlers, e.g. no Django ``LOGGING`` for
    it), log to stderr at ``loglevel`` in Celery's formats; the supervisor
    forwards children's stderr to its own log. Unlike Celery, a root logger
    or ``celery.task`` logger the app already configured is left alone.
    """
    import logging

    TaskFormatter = for_app(app).task_formatter  # noqa: N806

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
