"""End-to-end interop: Burmese workers next to real Celery producers/workers on one Redis."""

import os
import re
import signal
import sys
import time
from datetime import UTC, datetime
from decimal import Decimal
from uuid import UUID

import pytest
from conftest import needs_celery
from workers import start_burmese_worker, start_celery_worker, stop_worker, wait_for


def _tasks():
    from sampleapp import tasks

    return tasks


def _start_celery(concurrency, log_path, timeout=60):
    proc = start_celery_worker(concurrency=concurrency, log_path=log_path)

    def ready():
        if proc.poll() is not None:
            raise RuntimeError(f"celery worker exited early:\n{log_path.read_text()}")
        return " ready." in log_path.read_text(errors="replace")

    try:
        wait_for(ready, timeout=timeout)
    except BaseException:
        stop_worker(proc)
        raise
    return proc


@pytest.fixture
def burmese_worker(django_app, tmp_path):
    proc = start_burmese_worker(concurrency=2, log_path=tmp_path / "burmese-worker.log")
    try:
        yield proc
    finally:
        stop_worker(proc)


def test_types_roundtrip(django_app, burmese_worker):
    value = {
        "dt": datetime(2026, 1, 2, 3, 4, 5, tzinfo=UTC),
        "d": Decimal("1.50"),
        "u": UUID(int=1),
        "s": "ünïcødé 🐍",
        "big": "ü🐍" * (2**20 // 2),
    }
    got = _tasks().echo.delay(value).get(timeout=30)
    assert got == value


def test_noisy_task_does_not_break_ipc(django_app, burmese_worker):
    t = _tasks()
    assert t.noisy.delay().get(timeout=15) == "quiet"
    assert t.add.delay(2, 2).get(timeout=10) == 4


def test_dashboard_records_lifecycle(django_app, burmese_worker, redis_client):
    r = _tasks().retry_then_succeed.delay()
    assert r.get(timeout=30) == "ok after 2"
    key = f"burmese:task:{r.id}"
    # The record is written by the worker around storing the result: poll.
    wait_for(lambda: redis_client.hget(key, "state") == b"SUCCESS", timeout=10)
    rec = redis_client.hgetall(key)
    assert rec[b"state"] == b"SUCCESS"
    assert rec[b"retries"] == b"2"


@needs_celery
def test_mixed_fleet_exactly_once(django_app, redis_client, tmp_path):
    t = _tasks()
    celery_log = tmp_path / "celery-worker.log"
    celery = _start_celery(2, celery_log)
    try:
        burmese = start_burmese_worker(concurrency=2, log_path=tmp_path / "burmese-worker.log")
        try:
            adds = [t.add.delay(i, i) for i in range(200)]
            hooks = [t.hooked.delay(i) for i in range(200)]
            for i, r in enumerate(adds):
                assert r.get(timeout=60) == 2 * i
            for i, r in enumerate(hooks):
                assert r.get(timeout=60) == i
            all_ids = {r.id for r in adds + hooks}

            # Every task has a stored result.
            for tid in all_ids:
                assert redis_client.exists(f"celery-task-meta-{tid}"), tid

            # Each hooked task started exactly once (Celery runs before_start
            # before storing the result, so these are all in by now).
            for r in hooks:
                calls = redis_client.lrange(f"testapp:hooks:{r.id}", 0, -1)
                assert calls.count(b"before_start") == 1, (r.id, calls)

            # Burmese ran what it has records for; Celery logged what it received.
            def burmese_ids():
                return {
                    k.decode().removeprefix("burmese:task:")
                    for k in redis_client.scan_iter("burmese:task:*")
                }

            received = re.compile(r"Task sampleapp\.tasks\.\w+\[([0-9a-f-]{36})\] received")

            def celery_ids():
                return received.findall(celery_log.read_text(errors="replace"))

            # Burmese writes its record around the result store and Celery's log
            # may lag: poll until the two together account for every task.
            def covered():
                return burmese_ids() | set(celery_ids()) == all_ids

            wait_for(covered, timeout=60)
            by_burmese = burmese_ids()
            by_celery = celery_ids()
            assert len(by_celery) == len(set(by_celery)), "Celery received a task twice"
            by_celery = set(by_celery)
            assert by_burmese & by_celery == set(), "a task ran on both workers"
            assert by_burmese | by_celery == all_ids

            # Burmese-side single execution: every record reaches a finished first
            # attempt (records are written at Received and reach SUCCESS only
            # after the result store, so poll), and no message is left to be
            # redelivered. Gap: a Burmese double-run of one message would still
            # leave a single retries-0 record; the hooked before_start count
            # above covers that path.
            def not_done():
                bad = {}
                for tid in by_burmese:
                    rec = redis_client.hgetall(f"burmese:task:{tid}")
                    if rec.get(b"state") != b"SUCCESS" or rec.get(b"retries") != b"0":
                        bad[tid] = rec
                return bad

            def settled():
                return (
                    not not_done()
                    and redis_client.hlen("unacked") == 0
                    and redis_client.llen("celery") == 0
                )

            try:
                wait_for(settled, timeout=60)
            except TimeoutError:
                pass
            assert not_done() == {}, "Burmese records not a finished first attempt"
            assert redis_client.hlen("unacked") == 0, "messages left in unacked"
            assert redis_client.llen("celery") == 0, "messages left in the queue"
            assert by_burmese and by_celery, "both workers should have taken work"
        finally:
            stop_worker(burmese)
    finally:
        stop_worker(celery)


def _tree_pss(pid):
    """(PSS of the whole process tree, PSS of the root process alone)."""
    import psutil

    root = psutil.Process(pid)
    total = own = 0
    for p in [root, *root.children(recursive=True)]:
        try:
            pss = p.memory_full_info().pss
        except psutil.NoSuchProcess:
            continue
        total += pss
        if p.pid == pid:
            own = pss
    return total, own


def _celery_running(celery_app):
    active = celery_app.control.inspect(timeout=1).active() or {}
    return sum(len(tasks) for tasks in active.values())


def _burmese_running(redis_client):
    return sum(
        redis_client.hget(k, "state") == b"STARTED"
        for k in redis_client.scan_iter("burmese:task:*")
    )


def _pss_with_16_in_flight(proc, running):
    sleeps = [_tasks().sleep_for.delay(5) for _ in range(16)]
    wait_for(lambda: running() == 16, timeout=10)
    pss = _tree_pss(proc.pid)
    for r in sleeps:
        r.get(timeout=30)
    return pss


@pytest.mark.skipif(sys.platform != "linux", reason="PSS needs Linux")
def test_memory_vs_celery(celery_peer_app, redis_client, tmp_path):
    celery = _start_celery(16, tmp_path / "celery-worker.log", timeout=120)
    try:
        celery_pss, _ = _pss_with_16_in_flight(celery, lambda: _celery_running(celery_peer_app))
    finally:
        stop_worker(celery)

    burmese = start_burmese_worker(
        concurrency=16,
        extra_args=["--processes", "2"],
        log_path=tmp_path / "burmese-worker.log",
        ready_timeout=120,
    )
    try:
        burmese_pss, supervisor_pss = _pss_with_16_in_flight(
            burmese, lambda: _burmese_running(redis_client)
        )
    finally:
        stop_worker(burmese)

    mib = 2**20
    print(
        f"\nPSS with 16 tasks in flight: celery -c 16 = {celery_pss / mib:.1f} MiB, "
        f"burmese -c 16 --processes 2 = {burmese_pss / mib:.1f} MiB "
        f"({burmese_pss / celery_pss:.2f}x); burmese supervisor alone = "
        f"{supervisor_pss / mib:.1f} MiB"
    )
    assert burmese_pss < 0.5 * celery_pss


@pytest.mark.parametrize("second", ["burmese", pytest.param("celery", marks=needs_celery)])
def test_restore_after_burmese_crash(django_app, redis_client, tmp_path, second):
    t = _tasks()
    first = start_burmese_worker(concurrency=2, log_path=tmp_path / "first.log")
    try:
        r = t.add.apply_async((20, 22), countdown=5)
        wait_for(lambda: redis_client.hlen("unacked") == 1, timeout=10)
        os.killpg(first.pid, signal.SIGKILL)  # crash while the ETA message is held
        first.wait()
    finally:
        stop_worker(first)
    assert redis_client.hlen("unacked") == 1
    assert not redis_client.exists(f"celery-task-meta-{r.id}")

    # Pretend the visibility timeout (3600s) has passed.
    (tag,) = redis_client.zrange("unacked_index", 0, -1)
    redis_client.zadd("unacked_index", {tag: time.time() - 3601})

    if second == "burmese":
        proc = start_burmese_worker(concurrency=2, log_path=tmp_path / "second.log")
    else:
        proc = _start_celery(2, tmp_path / "second.log")
    try:
        assert r.get(timeout=60) == 42
    finally:
        stop_worker(proc)


@pytest.fixture
def one_process_two_threads(django_app, tmp_path):
    proc = start_burmese_worker(
        concurrency=None,
        extra_args=["--processes", "1", "--threads", "2"],
        log_path=tmp_path / "burmese-worker.log",
    )
    try:
        yield proc
    finally:
        stop_worker(proc)


def test_hard_limit_sibling_worker_lost(django_app, one_process_two_threads):
    """A hard limit kills the whole process: the other task in it is lost too
    (Celery prefork has one task per process, so this is Burmese-only)."""
    t = _tasks()
    sibling = t.sleep_for.delay(30)
    time.sleep(1)
    limited = t.hard_limited.delay()
    with pytest.raises(Exception) as ei:
        limited.get(timeout=20)
    assert type(ei.value).__name__ == "TimeLimitExceeded"
    with pytest.raises(Exception) as ei:
        sibling.get(timeout=10)
    assert type(ei.value).__name__ == "WorkerLostError"


def test_soft_time_limit_threads(django_app, one_process_two_threads):
    """With several threads the limit is an async exception: it interrupts
    Python code (here a busy loop), not a blocking C call."""
    t = _tasks()
    assert t.soft_limited_cpu.delay().get(timeout=10) == "soft"


def test_sigquit_cold_requeues_acks_late(django_app, redis_client, tmp_path):
    """SIGQUIT is a cold shutdown: running acks_late tasks go back on the queue
    at once (not after the visibility timeout) and another worker runs them."""
    t = _tasks()
    first = start_burmese_worker(concurrency=2, log_path=tmp_path / "first.log")
    try:
        r = t.late_sleep.delay()
        wait_for(lambda: redis_client.get(f"testapp:attempts:{r.id}") == b"1")
        time.sleep(0.5)
        os.kill(first.pid, signal.SIGQUIT)
        assert first.wait(timeout=10) != 0
    finally:
        stop_worker(first)
    assert redis_client.llen("celery") == 1
    second = start_burmese_worker(concurrency=2, log_path=tmp_path / "second.log")
    try:
        assert r.get(timeout=20) == "done"
    finally:
        stop_worker(second)


# -- Burmese and Celery clients and workers mixed on one Redis -----------------


@needs_celery
def test_burmese_client_celery_worker(django_app, tmp_path):
    from sampleapp import tasks  # Burmese tasks; only a real Celery worker runs

    log = tmp_path / "celery-worker.log"
    proc = _start_celery(2, log)
    try:
        r = tasks.add.delay(2, 3)
        assert r.get(timeout=10) == 5
        assert f"Task sampleapp.tasks.add[{r.id}] received" in log.read_text(errors="replace")
    finally:
        stop_worker(proc)


@needs_celery
def test_celery_client_burmese_app_worker(celery_peer_app, burmese_worker):
    from celery_peer import tasks  # Celery tasks; only `burmese -A proj worker` runs

    assert tasks.add.delay(2, 3).get(timeout=10) == 5


@needs_celery
def test_burmese_retry_runs_on_celery_worker(django_app, tmp_path):
    from sampleapp import tasks

    proc = _start_celery(2, tmp_path / "celery-worker.log")
    try:
        assert tasks.retry_then_succeed.delay().get(timeout=30) == "ok after 2"
    finally:
        stop_worker(proc)
