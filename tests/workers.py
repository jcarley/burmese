"""Helpers to run real Celery / Burmese workers as subprocesses."""

import os
import signal
import subprocess
import sys
import tempfile
import time
from pathlib import Path

APP_DIR = Path(__file__).resolve().parent.parent / "testapps" / "django_app"


def wait_for(pred, timeout=15):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if pred():
            return
        time.sleep(0.1)
    raise TimeoutError(f"condition not met within {timeout}s")


def _spawn(cmd, log_path, env=None):
    # Worker output goes to a file (never an undrained PIPE: `noisy` prints 10k lines).
    log = open(log_path, "wb") if log_path else subprocess.DEVNULL
    try:
        return subprocess.Popen(
            cmd,
            cwd=APP_DIR,
            env=env,
            stdout=log,
            stderr=subprocess.STDOUT,
            stdin=subprocess.DEVNULL,
            start_new_session=True,
        )
    finally:
        if log_path:
            log.close()


# The Burmese test app (`burmese`), and its real-Celery twin (task names alike).
BURMESE_APP = "proj"
CELERY_APP = "celery_peer"


def start_celery_worker(concurrency=2, log_path=None, app=CELERY_APP):
    cmd = [
        sys.executable, "-m", "celery", "-A", app, "worker",
        "-P", "prefork", "-c", str(concurrency), "-l", "info",
    ]  # fmt: skip
    return _spawn(cmd, log_path)


def start_burmese_worker(
    concurrency=2,
    extra_args=(),
    log_path=None,
    ready_timeout=30,
    extra_env=None,
    loglevel="info",
    app=BURMESE_APP,
):
    """Run `burmese -A APP worker [-c N] ...` and wait until it logs ``ready.``.

    ``concurrency=None`` leaves out ``-c`` (so ``--processes``/``--threads``
    aren't capped), ``loglevel=None`` leaves out ``-l``. ``extra_env`` is added to the worker's environment only.
    Without ``log_path`` a temporary log is used and removed by
    :func:`stop_worker`. The worker runs in its own session, so its pool children
    share its process group (``os.killpg(proc.pid, ...)`` reaches them all).
    """
    tmp_log = log_path is None
    if tmp_log:
        fd, log_path = tempfile.mkstemp(prefix="burmese-worker-", suffix=".log")
        os.close(fd)
    log_path = Path(log_path)
    cmd = [sys.executable, "-m", "burmese", "-A", app, "worker"]
    if loglevel is not None:
        cmd += ["-l", loglevel]
    if concurrency is not None:
        cmd += ["-c", str(concurrency)]
    cmd += list(extra_args)
    env = {
        **os.environ,
        "BURMESE_TEST_REDIS_URL": os.environ.get(
            "BURMESE_TEST_REDIS_URL", "redis://localhost:6379/15"
        ),
        "DJANGO_SETTINGS_MODULE": "proj.settings",
        **(extra_env or {}),
    }
    proc = _spawn(cmd, log_path, env=env)
    proc.burmese_tmp_log = log_path if tmp_log else None

    def ready():
        if proc.poll() is not None:
            raise RuntimeError(f"burmese worker exited early:\n{log_path.read_text()}")
        return " ready." in log_path.read_text(errors="replace")

    try:
        wait_for(ready, timeout=ready_timeout)
    except BaseException:
        stop_worker(proc)
        raise
    return proc


def stop_worker(proc, timeout=10):
    """SIGTERM the worker, SIGKILL its whole group after ``timeout``, and in
    any case SIGKILL whatever is left in the group (no leaked children)."""
    if proc.poll() is None:
        proc.send_signal(signal.SIGTERM)
        try:
            proc.wait(timeout=timeout)
        except subprocess.TimeoutExpired:
            pass
    try:
        os.killpg(proc.pid, signal.SIGKILL)  # whole group: pool children too
    except (ProcessLookupError, PermissionError):
        pass
    proc.wait()
    tmp_log = getattr(proc, "burmese_tmp_log", None)
    if tmp_log:
        Path(tmp_log).unlink(missing_ok=True)
