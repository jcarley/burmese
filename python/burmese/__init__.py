"""Burmese: a Rust replacement for Celery. Import it where you imported ``celery``."""

from __future__ import annotations

import importlib
from typing import Any

from burmese import _native

__version__: str = _native.version()

# Loaded on first use (PEP 562), so the worker's supervisor, which imports only
# burmese._native, runs no other burmese module.
_LAZY = {
    "Celery": "burmese.app",
    "shared_task": "burmese.app",
    "Queue": "burmese._queue",
    "Task": "burmese.task",
    "current_app": "burmese._state",
}

__all__ = ["Celery", "Queue", "Task", "__version__", "current_app", "shared_task"]


def __getattr__(name: str) -> Any:
    module = _LAZY.get(name)
    if module is None:
        raise AttributeError(f"module 'burmese' has no attribute {name!r}")
    value = getattr(importlib.import_module(module), name)
    globals()[name] = value
    return value


def __dir__() -> list[str]:
    return sorted({*globals(), *_LAZY})
