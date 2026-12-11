"""The per-process ``_native.Dashboard`` the admin views read through."""

from __future__ import annotations

import os
import threading
from datetime import datetime
from typing import Any

from django.conf import settings

_lock = threading.Lock()
_pid: int | None = None
_dashboard: Any = None
# A parent's dashboard, inherited by a fork (gunicorn --preload): kept, never
# dropped, since its runtime's threads don't exist in the child.
_orphans: list[Any] = []

TIMES = ("eta", "received_at", "started_at", "finished_at")


def celery_app() -> Any:
    """``settings.BURMESE_CELERY_APP`` ("proj.celery:app"), else the current
    Burmese app, else Celery's current app."""
    spec = getattr(settings, "BURMESE_CELERY_APP", None)
    if spec:
        from burmese._app import find_app

        return find_app(spec)
    from burmese import _state

    if _state._current_app is not None:
        return _state._current_app
    from celery import current_app

    return current_app._get_current_object()


def get_dashboard() -> Any:
    """This process's dashboard, connected on first use.

    Raises ``ValueError`` for a non-Redis broker or result backend, and
    ``RuntimeError`` if Redis can't be reached (tried again on the next call).
    """
    global _pid, _dashboard
    with _lock:
        if _pid != os.getpid():
            if _dashboard is not None:
                _orphans.append(_dashboard)
            _pid, _dashboard = os.getpid(), None
        if _dashboard is None:
            from burmese import _native
            from burmese.cli import _check_redis, redis_config

            app = celery_app()
            checks = [("brokers", app.conf.broker_url)]
            if app.conf.result_backend:
                checks.append(("result backends", app.conf.result_backend))
            for kind, url in checks:
                error = _check_redis(kind, url)
                if error:
                    raise ValueError(error)
            from burmese._compat import for_app

            _dashboard = _native.Dashboard(redis_config(app.conf, for_app(app).queues(app)))
        return _dashboard


def label(row: dict[str, Any]) -> str:
    """The state as the dashboard shows it."""
    if row["queued"]:
        return "Queued"
    if row["celery_worker"]:
        return f"{row['state']} (run by a Celery worker)"
    bucket = row["bucket"]
    if bucket == "SCHEDULED":
        return "Scheduled"
    if bucket == "RETRY" and row["state"] == "RECEIVED":
        return "Retry (waiting)"
    if row["state"] == "PENDING":
        return "Queued (last seen)"
    return row["state"]


def prepare(row: dict[str, Any]) -> dict[str, Any]:
    """``row`` with aware datetimes, its label and its latest time."""
    for key in TIMES:
        if row[key]:
            row[key] = datetime.fromisoformat(row[key])
    row["label"] = label(row)
    row["when"] = row["finished_at"] or row["started_at"] or row["received_at"] or row["eta"]
    return row


def prepare_worker(worker: dict[str, Any]) -> dict[str, Any]:
    """``worker`` with aware datetimes."""
    for key in ("started_at", "last_seen"):
        worker[key] = datetime.fromisoformat(worker[key])
    return worker
