"""A real-Celery twin of the test app (`celery -A celery_peer worker`).

Its tasks carry the Burmese test app's names, so the test suite runs every
baseline test against real Celery too (the oracle), and Burmese and Celery
clients and workers can be mixed on one Redis.
"""

from .celery import app

__all__ = ("app",)
