"""Loading the user's Celery app."""

from __future__ import annotations

from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from celery import Celery


def load_app(spec: str) -> Celery:
    """Load and finalize the Celery app named by ``spec`` (as ``celery -A`` does).

    Importing the default modules fires Celery's Django fixup, which runs
    ``django.setup()`` before the task modules are imported.
    """
    from celery.app.utils import find_app

    app = find_app(spec)
    app.set_current()
    app.loader.import_default_modules()
    app.tasks  # noqa: B018 - accessing the registry finalizes the app
    return app
