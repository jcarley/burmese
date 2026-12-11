"""Baseline tests pinning real Celery behavior (the oracle Burmese must match)."""

import time
from datetime import UTC, datetime, timedelta

import pytest
from conftest import LEGS
from workers import wait_for

# Every baseline test runs unchanged on each leg (conftest.LEGS): real Celery,
# a Burmese worker on the Celery app, and Burmese end to end.
pytestmark = pytest.mark.parametrize("worker_kind", LEGS, indirect=True)


def test_add_roundtrip(tasks, celery_worker):
    t = tasks
    assert t.add.delay(2, 3).get(timeout=10) == 5


def test_failure_raises_original_type(tasks, celery_worker):
    t = tasks
    with pytest.raises(ValueError, match="kaboom"):
        t.boom.delay("kaboom").get(timeout=10)


def test_retry_then_succeed(tasks, celery_worker):
    t = tasks
    assert t.retry_then_succeed.delay().get(timeout=20) == "ok after 2"


def test_always_retry_ends_in_failure(tasks, celery_worker):
    t = tasks
    with pytest.raises(RuntimeError, match="nope"):
        t.always_retry.delay().get(timeout=20)


def test_unknown_task_fails(client_app, celery_worker):
    with pytest.raises(Exception) as ei:
        client_app.send_task("nope.missing").get(timeout=10)
    assert type(ei.value).__name__ == "NotRegistered"


def test_expired_is_revoked(tasks, celery_worker):
    t = tasks
    r = t.add.apply_async((1, 1), expires=datetime.now(UTC) - timedelta(seconds=1))
    with pytest.raises(Exception):
        r.get(timeout=10)
    assert r.state == "REVOKED"


def test_die_reports_worker_lost(tasks, celery_worker):
    t = tasks
    with pytest.raises(Exception) as ei:
        t.die.delay().get(timeout=15)
    assert type(ei.value).__name__ == "WorkerLostError"
    assert t.add.delay(1, 1).get(timeout=10) == 2


def test_unencodable_fails_cleanly(tasks, celery_worker):
    t = tasks
    with pytest.raises(Exception) as ei:
        t.unencodable.delay().get(timeout=10)
    assert type(ei.value).__name__ == "EncodeError"


def test_orm_task(tasks, celery_worker):
    from django.contrib.auth.models import User

    t = tasks
    # The worker reads the same database as this process (a local
    # db.sqlite3 may hold a dev's own users): compare, don't assume empty.
    assert t.count_users.delay().get(timeout=10) == User.objects.count()


def test_hooks_fire(tasks, celery_worker, redis_client):
    t = tasks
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


def _celery_version():
    import celery

    return tuple(int(p) for p in celery.__version__.split(".")[:2])


def _redis():
    import redis
    from django.conf import settings

    return redis.Redis.from_url(settings.CELERY_BROKER_URL)


def _attempts(task_id):
    return int(_redis().get(f"testapp:attempts:{task_id}") or 0)


def test_acks_late_reject_on_worker_lost_redelivers(tasks, celery_worker):
    t = tasks
    r = t.late_dies_once.delay()
    assert r.get(timeout=30) == "survived"
    assert _attempts(r.id) == 2


def test_acks_late_worker_lost_is_not_redelivered(tasks, celery_worker):
    t = tasks
    r = t.late_dies.delay()
    with pytest.raises(Exception) as ei:
        r.get(timeout=20)
    assert type(ei.value).__name__ == "WorkerLostError"
    time.sleep(3)
    assert _attempts(r.id) == 1


def test_ignore_result_task_option(tasks, celery_worker):
    t = tasks
    r = t.ignored.delay()
    wait_for(lambda: _redis().exists(f"testapp:ran:{r.id}"))
    time.sleep(1)
    assert r.state == "PENDING"
    assert not _redis().exists(f"celery-task-meta-{r.id}")


def test_store_errors_even_if_ignored(tasks, client_app, celery_worker):
    t = tasks
    r = t.ignored_boom.delay()  # .get() on it returns at once: the result is "ignored"
    fresh = client_app.AsyncResult(r.id)
    wait_for(lambda: fresh.state == "FAILURE", timeout=10)
    assert isinstance(fresh.result, ValueError) and str(fresh.result) == "stored"


def test_track_started(tasks, celery_worker):
    t = tasks
    r = t.tracked.delay(3)
    wait_for(lambda: r.state == "STARTED", timeout=10)
    assert "@" in r.info["hostname"]
    assert isinstance(r.info["pid"], int)
    assert r.get(timeout=10) == 3


def test_ignore_stores_nothing(tasks, celery_worker):
    t = tasks
    r = t.ignores.delay()
    wait_for(lambda: _redis().exists(f"testapp:ran:{r.id}"))
    time.sleep(1)
    assert r.state == "PENDING"


def test_reject_requeue_acks_late(tasks, celery_worker):
    t = tasks
    r = t.late_rejects_once.delay()
    assert r.get(timeout=20) == "second"


def test_reject_no_requeue_fails(tasks, worker_kind, celery_worker):
    if worker_kind == "celery" and _celery_version() < (5, 7):
        pytest.skip("Celery 5.3 stores nothing for Reject(requeue=False); Burmese follows 5.7")
    t = tasks
    with pytest.raises(Exception) as ei:
        t.rejects.delay().get(timeout=10)
    assert type(ei.value).__name__ == "Reject"


def test_hard_time_limit(tasks, celery_worker):
    t = tasks
    with pytest.raises(Exception) as ei:
        t.hard_limited.delay().get(timeout=20)
    assert type(ei.value).__name__ == "TimeLimitExceeded"
    assert t.add.delay(1, 1).get(timeout=10) == 2


def test_soft_time_limit_interrupts_sleep(tasks, celery_worker):
    t = tasks
    assert t.soft_limited.delay().get(timeout=10) == "soft"


def test_rate_limit_spaces_runs(tasks, celery_worker):
    t = tasks
    results = [t.rate_limited.delay() for _ in range(3)]
    times = sorted(r.get(timeout=20) for r in results)
    # Celery 5.3's bucket lets a burst of 2 through, 5.7's doesn't: check only
    # that the runs were spread out (consumer.rs tests pin Burmese's spacing).
    assert times[-1] - times[0] >= 0.8, times
