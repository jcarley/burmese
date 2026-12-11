"""Baseline tests pinning real Celery behavior (the oracle Burmese must match)."""

import time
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


def _redis():
    import redis
    from django.conf import settings

    return redis.Redis.from_url(settings.CELERY_BROKER_URL)


def _attempts(task_id):
    return int(_redis().get(f"testapp:attempts:{task_id}") or 0)


def test_acks_late_reject_on_worker_lost_redelivers(django_app, celery_worker):
    t = _tasks()
    r = t.late_dies_once.delay()
    assert r.get(timeout=30) == "survived"
    assert _attempts(r.id) == 2


def test_acks_late_worker_lost_is_not_redelivered(django_app, celery_worker):
    t = _tasks()
    r = t.late_dies.delay()
    with pytest.raises(Exception) as ei:
        r.get(timeout=20)
    assert type(ei.value).__name__ == "WorkerLostError"
    time.sleep(3)
    assert _attempts(r.id) == 1


def test_ignore_result_task_option(django_app, celery_worker):
    t = _tasks()
    r = t.ignored.delay()
    wait_for(lambda: _redis().exists(f"testapp:ran:{r.id}"))
    time.sleep(1)
    assert r.state == "PENDING"
    assert not _redis().exists(f"celery-task-meta-{r.id}")


def test_store_errors_even_if_ignored(django_app, celery_worker):
    t = _tasks()
    r = t.ignored_boom.delay()  # .get() on it returns at once: the result is "ignored"
    fresh = django_app.AsyncResult(r.id)
    wait_for(lambda: fresh.state == "FAILURE", timeout=10)
    assert isinstance(fresh.result, ValueError) and str(fresh.result) == "stored"


def test_track_started(django_app, celery_worker):
    t = _tasks()
    r = t.tracked.delay(3)
    wait_for(lambda: r.state == "STARTED", timeout=10)
    assert "@" in r.info["hostname"]
    assert isinstance(r.info["pid"], int)
    assert r.get(timeout=10) == 3


def test_ignore_stores_nothing(django_app, celery_worker):
    t = _tasks()
    r = t.ignores.delay()
    wait_for(lambda: _redis().exists(f"testapp:ran:{r.id}"))
    time.sleep(1)
    assert r.state == "PENDING"


def test_reject_requeue_acks_late(django_app, celery_worker):
    t = _tasks()
    r = t.late_rejects_once.delay()
    assert r.get(timeout=20) == "second"


@pytest.mark.skipif(
    tuple(int(p) for p in __import__("celery").__version__.split(".")[:2]) < (5, 7),
    reason="Celery 5.3 stores nothing for Reject(requeue=False); Burmese follows 5.7",
)
def test_reject_no_requeue_fails(django_app, celery_worker):
    t = _tasks()
    with pytest.raises(Exception) as ei:
        t.rejects.delay().get(timeout=10)
    assert type(ei.value).__name__ == "Reject"


def test_hard_time_limit(django_app, celery_worker):
    t = _tasks()
    with pytest.raises(Exception) as ei:
        t.hard_limited.delay().get(timeout=20)
    assert type(ei.value).__name__ == "TimeLimitExceeded"
    assert t.add.delay(1, 1).get(timeout=10) == 2


def test_soft_time_limit_interrupts_sleep(django_app, celery_worker):
    t = _tasks()
    assert t.soft_limited.delay().get(timeout=10) == "soft"


def test_rate_limit_spaces_runs(django_app, celery_worker):
    t = _tasks()
    results = [t.rate_limited.delay() for _ in range(3)]
    times = sorted(r.get(timeout=20) for r in results)
    # Celery 5.3's bucket lets a burst of 2 through, 5.7's doesn't: check only
    # that the runs were spread out (consumer.rs tests pin Burmese's spacing).
    assert times[-1] - times[0] >= 0.8, times
