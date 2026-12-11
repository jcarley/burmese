"""Process and thread state: the current app and the running task (``celery._state``)."""

from __future__ import annotations

import threading
import weakref
from typing import Any

_local = threading.local()
_current_app: Any = None
_apps: weakref.WeakSet = weakref.WeakSet()
# Process-wide, as Celery's: set in worker processes, where result.get() must raise.
_task_join_will_block = False


def _stack() -> list[Any]:
    stack = getattr(_local, "tasks", None)
    if stack is None:
        stack = _local.tasks = []
    return stack


def push_task(task: Any) -> None:
    _stack().append(task)


def pop_task() -> None:
    _stack().pop()


def get_current_task() -> Any:
    """The task running in this thread, or ``None``."""
    stack = _stack()
    return stack[-1] if stack else None


def get_current_worker_task() -> Any:
    """The running task, unless it was called directly (``task()``): its
    request is a message's, so tasks it sends are its children."""
    for task in reversed(_stack()):
        if not task.request.called_directly:
            return task
    return None


def _register_app(app: Any) -> None:
    _apps.add(app)


def all_apps() -> list[Any]:
    return list(_apps)


def set_current_app(app: Any) -> None:
    global _current_app
    _current_app = app


def get_current_app() -> Any:
    """The app set last (``Celery(set_as_current=True)``), else a default one."""
    if _current_app is None:
        from burmese.app import Celery

        Celery("default")  # sets itself as current
    return _current_app


def task_join_will_block() -> bool:
    return _task_join_will_block


def _set_task_join_will_block(blocks: bool) -> None:
    global _task_join_will_block
    _task_join_will_block = blocks


class _CurrentApp:
    """``burmese.current_app``: always the current app."""

    def __getattr__(self, name: str) -> Any:
        return getattr(get_current_app(), name)

    def _get_current_object(self) -> Any:
        return get_current_app()

    def __repr__(self) -> str:
        return repr(get_current_app())


current_app = _CurrentApp()
