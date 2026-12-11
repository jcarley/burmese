"""Process and thread state: the current app and the running task (``celery._state``)."""

from __future__ import annotations

import threading
from typing import Any

_local = threading.local()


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
