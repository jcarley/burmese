"""Task logging, as ``celery.utils.log`` and ``celery.app.log``.

Task loggers are children of ``celery.task``, Celery's own name, so the worker
(and any logging config written for Celery) handles both kinds of app alike.
"""

from __future__ import annotations

import logging

RESERVED_LOGGER_NAMES = {"celery", "celery.task"}
task_logger = logging.getLogger("celery.task")


def get_task_logger(name: str) -> logging.Logger:
    """Get logger for task module by name."""
    if name in RESERVED_LOGGER_NAMES:
        raise RuntimeError(f"Logger name {name!r} is reserved!")
    logger = logging.getLogger(name)
    logger.parent = task_logger
    return logger


class TaskFormatter(logging.Formatter):
    """Formatter for tasks, adding the task name and id."""

    def format(self, record: logging.LogRecord) -> str:
        from burmese._state import get_current_task

        task = get_current_task()
        request = getattr(task, "request", None) if task else None
        if task and request is not None and getattr(request, "id", None):
            record.__dict__.update(task_id=request.id, task_name=task.name)
        else:
            record.__dict__.setdefault("task_name", "???")
            record.__dict__.setdefault("task_id", "???")
        return super().format(record)
