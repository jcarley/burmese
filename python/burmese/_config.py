"""App configuration, read as Celery reads it (``app.conf``).

Layers, lowest first: Celery's defaults, ``config_from_object`` sources
(resolved lazily, on the first read, as Celery does, so a Django app can name
``django.conf:settings`` before Django is set up), the ``Celery(broker=...,
backend=...)`` arguments, then ``conf.update`` / attribute assignment.
Only Celery 5's lowercase names are understood.
"""

from __future__ import annotations

import importlib
import os
from collections.abc import Iterator, MutableMapping
from datetime import timedelta
from typing import Any

# Celery 5.7's defaults (celery.app.defaults) for every key Burmese reads.
DEFAULTS: dict[str, Any] = {
    "broker_url": None,
    "broker_transport_options": {},
    "broker_connection_retry": True,
    "broker_connection_retry_on_startup": None,
    "broker_connection_max_retries": 100,
    "result_backend": None,
    "result_expires": timedelta(days=1),
    "redis_socket_timeout": 120.0,
    "redis_socket_connect_timeout": None,
    "task_default_queue": "celery",
    "task_default_priority": None,
    "task_queues": None,
    "task_routes": None,
    "task_serializer": "json",
    "task_annotations": None,
    "task_acks_late": False,
    "task_acks_on_failure_or_timeout": True,
    "task_reject_on_worker_lost": None,
    "task_always_eager": False,
    "task_eager_propagates": False,
    "task_time_limit": None,
    "task_soft_time_limit": None,
    "task_track_started": False,
    "task_ignore_result": False,
    "task_store_errors_even_if_ignored": False,
    "task_default_rate_limit": None,
    "timezone": None,
    "enable_utc": True,
    "imports": (),
    "include": (),
    "worker_concurrency": None,
    "worker_max_memory_per_child": None,
    "worker_max_tasks_per_child": None,
    "worker_hijack_root_logger": True,
    "worker_log_format": "[%(asctime)s: %(levelname)s/%(processName)s] %(message)s",
    "worker_task_log_format": (
        "[%(asctime)s: %(levelname)s/%(processName)s] %(task_name)s[%(task_id)s]: %(message)s"
    ),
    "worker_disable_rate_limits": False,
    "worker_prefetch_multiplier": 4,
    "worker_soft_shutdown_timeout": 0.0,
    "worker_eta_task_limit": None,
}


def _smart_import(path: str) -> Any:
    """Celery's loader: ``module:attr``, else a module, else ``module.attr``."""
    if ":" in path:
        module, _, attr = path.partition(":")
        return getattr(importlib.import_module(module), attr)
    try:
        return importlib.import_module(path)
    except ImportError:
        module, _, attr = path.rpartition(".")
        if not module:
            raise
        return getattr(importlib.import_module(module), attr)


def _items(obj: Any, prefix: str) -> Iterator[tuple[str, Any]]:
    """``obj``'s settings whose names start with ``prefix``; others are never read
    (reading a deprecated Django setting warns)."""
    if isinstance(obj, dict):
        yield from ((k, v) for k, v in obj.items() if k.startswith(prefix))
        return
    for key in dir(obj):
        if key.startswith(prefix) and not key.startswith("_"):
            yield key, getattr(obj, key)


def queue_names(queues: Any) -> list[str]:
    """The names in ``task_queues``: ``Queue`` objects, strings or a dict, deduplicated."""
    if not queues:
        return []
    if isinstance(queues, dict):
        queues = list(queues)
    names = (q if isinstance(q, str) else q.name for q in queues)
    return list(dict.fromkeys(n for n in names if n))


_MISSING = object()
_ENV = {"broker_url": "CELERY_BROKER_URL", "result_backend": "CELERY_RESULT_BACKEND"}


class Settings(MutableMapping):
    """``app.conf``: a mapping with attribute access over Celery's defaults."""

    def __init__(self, preconf: dict[str, Any] | None = None):
        object.__setattr__(self, "_sources", [])  # (obj or import path, prefix), oldest first
        object.__setattr__(self, "_preconf", dict(preconf or {}))
        object.__setattr__(self, "_changes", {})

    def config_from_object(self, obj: Any, namespace: str | None = None, force: bool = False) -> None:
        self._sources.append((obj, f"{namespace}_" if namespace else ""))
        if force:
            self._resolve()

    def _resolve(self) -> list[tuple[Any, str]]:
        """The sources, imported. They stay live: a setting changed on the object
        later (Django's ``override_settings``) is seen, as in Celery."""
        for i, (obj, prefix) in enumerate(self._sources):
            if isinstance(obj, str):
                self._sources[i] = (_smart_import(obj), prefix)
        return self._sources

    def _from_sources(self, key: str) -> Any:
        for obj, prefix in reversed(self._resolve()):  # a later source wins
            name = f"{prefix}{key.upper()}" if prefix else key
            value = obj.get(name, _MISSING) if isinstance(obj, dict) else getattr(obj, name, _MISSING)
            if value is not _MISSING:
                return value
        return _MISSING

    def _merged(self) -> dict[str, Any]:
        loaded: dict[str, Any] = {}
        for obj, prefix in self._resolve():
            for key, value in _items(obj, prefix):
                loaded[key[len(prefix):].lower() if prefix else key] = value
        return {**loaded, **self._preconf, **self._changes}

    # Mapping: the keys set anywhere; defaults are read through, never listed.
    def __getitem__(self, key: str) -> Any:
        if key in self._changes:
            return self._changes[key]
        if key in self._preconf:
            return self._preconf[key]
        value = self._from_sources(key)
        if value is not _MISSING:
            return value
        if key in DEFAULTS:
            return DEFAULTS[key]
        raise KeyError(key)

    def __setitem__(self, key: str, value: Any) -> None:
        self._changes[key] = value

    def __delitem__(self, key: str) -> None:
        del self._changes[key]

    def __iter__(self) -> Iterator[str]:
        return iter(self._merged())

    def __len__(self) -> int:
        return len(self._merged())

    def __contains__(self, key: object) -> bool:
        return key in self._changes or key in self._preconf or (
            isinstance(key, str) and self._from_sources(key) is not _MISSING
        )

    def __getattr__(self, key: str) -> Any:
        # Celery's Settings.broker_url / result_backend: the environment wins.
        env = _ENV.get(key)
        if env and os.environ.get(env):
            return os.environ[env]
        try:
            return self[key]
        except KeyError:
            raise AttributeError(key) from None

    def __setattr__(self, key: str, value: Any) -> None:
        self[key] = value

    def get(self, key: str, default: Any = None) -> Any:
        try:
            return self[key]
        except KeyError:
            return default
