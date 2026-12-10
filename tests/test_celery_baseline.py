"""Baseline tests pinning real Celery behavior (the oracle Burmese must match)."""

from datetime import UTC, datetime, timedelta

import pytest
from workers import wait_for

# Every baseline test runs unchanged against real Celery and against Burmese.
pytestmark = pytest.mark.parametrize("worker_kind", ["celery", "burmese"], indirect=True)


def _tasks():
    from sampleapp import tasks

    return tasks


def test_add_roundtrip(django_app, celery_worker):
    t = _tasks()
    assert t.add.delay(2, 3).get(timeout=10) == 5


def test_failure_raises_original_type(django_app, celery_worker):
    t = _tasks()
    with pytest.raises(ValueError, match="kaboom"):
        t.boom.delay("kaboom").get(timeout=10)


def test_retry_then_succeed(django_app, celery_worker):
    t = _tasks()
    assert t.retry_then_succeed.delay().get(timeout=20) == "ok after 2"


def test_always_retry_ends_in_failure(django_app, celery_worker):
    t = _tasks()
    with pytest.raises(RuntimeError, match="nope"):
        t.always_retry.delay().get(timeout=20)


def test_unknown_task_fails(django_app, celery_worker):
    with pytest.raises(Exception) as ei:
        django_app.send_task("nope.missing").get(timeout=10)
    assert type(ei.value).__name__ == "NotRegistered"


def test_expired_is_revoked(django_app, celery_worker):
    t = _tasks()
    r = t.add.apply_async((1, 1), expires=datetime.now(UTC) - timedelta(seconds=1))
    with pytest.raises(Exception):
        r.get(timeout=10)
    assert r.state == "REVOKED"


def test_die_reports_worker_lost(django_app, celery_worker):
    t = _tasks()
    with pytest.raises(Exception) as ei:
        t.die.delay().get(timeout=15)
    assert type(ei.value).__name__ == "WorkerLostError"
    assert t.add.delay(1, 1).get(timeout=10) == 2


def test_unencodable_fails_cleanly(django_app, celery_worker):
    t = _tasks()
    with pytest.raises(Exception) as ei:
        t.unencodable.delay().get(timeout=10)
    assert type(ei.value).__name__ == "EncodeError"


def test_orm_task(django_app, celery_worker):
    t = _tasks()
    assert t.count_users.delay().get(timeout=10) == 0


def test_hooks_fire(django_app, celery_worker, redis_client):
    t = _tasks()
    r = t.hooked.delay(1)
    r.get(timeout=10)
    key = f"testapp:hooks:{r.id}"
    # Real Celery stores the result BEFORE running on_success/after_return,
    # so the hooks can land slightly after .get() returns: wait for the last one.
    wait_for(lambda: redis_client.llen(key) >= 3, timeout=5)
    assert redis_client.lrange(key, 0, -1) == [
        b"before_start",
        b"on_success",
        b"after_return",
    ]
