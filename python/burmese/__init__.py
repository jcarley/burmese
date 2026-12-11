"""Burmese: a Rust replacement for the Celery worker."""

from burmese import _native
from burmese._queue import Queue

__version__: str = _native.version()

__all__ = ["Queue", "__version__"]
