"""The `burmese -A proj worker` CLI: config, sizing, running tasks, signals."""

import os
import signal
import subprocess
import sys

import psutil
import pytest

sys.path.insert(0, os.path.dirname(__file__))
from workers import APP_DIR, start_burmese_worker, stop_worker, wait_for  # noqa: E402


def _tasks():
    from sampleapp import tasks

    return tasks


@pytest.fixture
def burmese(tmp_path, django_app):
    """Starts Burmese workers (waiting for readiness) and always tears them down."""
    procs = []

    def start(**kw):
        log_path = tmp_path / f"burmese-{len(procs)}.log"
        proc = start_burmese_worker(log_path=log_path, **kw)
        proc.log_path = log_path
        procs.append(proc)
        return proc

    yield start
    for proc in procs:
        stop_worker(proc)


def _log(proc):
    return proc.log_path.read_text(errors="replace")


def _assert_clean_exit_log(proc):
    log = _log(proc)
    assert "Traceback" not in log, log
    assert "KeyboardInterrupt" not in log, log


def test_rejects_non_redis_broker(django_app):
    # The override reaches only the subprocess; this process keeps its env.
    env = {**os.environ, "BURMESE_TEST_REDIS_URL": "amqp://guest:secret@x//"}
    r = subprocess.run(
        [sys.executable, "-m", "burmese", "-A", "proj", "worker"],
        cwd=APP_DIR,
        env=env,
        capture_output=True,
        text=True,
        timeout=60,
    )
    assert r.returncode != 0
    assert "only Redis" in r.stderr, r.stderr
    assert "secret" not in r.stderr  # credentials aren't echoed
    assert "Traceback" not in r.stderr, r.stderr


def test_sizing_flags(burmese):
    proc = burmese(concurrency=None, extra_args=["--processes", "2", "--threads", "3"])
    assert "2 × 3" in _log(proc)
    [zygote] = psutil.Process(proc.pid).children()

    def two_workers():
        return len(zygote.children()) == 2

    wait_for(two_workers, timeout=15)


def test_worker_starts_and_runs_add(burmese):
    burmese()
    assert _tasks().add.delay(2, 3).get(timeout=15) == 5


def test_ctrl_c_lets_running_task_finish(burmese, redis_client):
    proc = burmese()
    res = _tasks().sleep_for.delay(3)

    def started():
        return redis_client.hget(f"burmese:task:{res.id}", "state") == b"STARTED"

    wait_for(started, timeout=15)
    # Like a terminal's Ctrl-C: the whole process group gets SIGINT.
    os.killpg(proc.pid, signal.SIGINT)
    assert proc.wait(timeout=20) == 0
    assert res.get(timeout=5) is None
    assert res.state == "SUCCESS"
    _assert_clean_exit_log(proc)
    assert "warm shutdown" in _log(proc).lower()


def test_sigterm_warm_shutdown_requeues_eta(burmese, redis_client):
    proc = burmese()
    _tasks().add.apply_async((1, 1), countdown=3600)
    wait_for(lambda: redis_client.hlen("unacked") == 1, timeout=15)
    proc.send_signal(signal.SIGTERM)
    assert proc.wait(timeout=10) == 0
    assert redis_client.llen("celery") == 1
    assert redis_client.hlen("unacked") == 0
    _assert_clean_exit_log(proc)
