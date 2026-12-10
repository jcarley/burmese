"""Burmese: a Rust replacement for the Celery worker."""

from burmese import _native

__version__: str = _native.version()

__all__ = ["__version__"]
