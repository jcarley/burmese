"""Burmese: a Rust replacement for Celery. Import it where you imported ``celery``."""

from burmese import _native
from burmese._queue import Queue
from burmese._state import current_app
from burmese.app import Celery, shared_task
from burmese.task import Task

__version__: str = _native.version()

__all__ = ["Celery", "Queue", "Task", "__version__", "current_app", "shared_task"]
