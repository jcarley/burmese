"""Helpers to run real Celery / Burmese workers as subprocesses."""

import os
import signal
import subprocess
import sys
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


def _spawn(cmd, log_path):
    # Worker output goes to a file (never an undrained PIPE: `noisy` prints 10k lines).
    log = open(log_path, "wb") if log_path else subprocess.DEVNULL
    try:
        return subprocess.Popen(
            cmd,
            cwd=APP_DIR,
            stdout=log,
            stderr=subprocess.STDOUT,
            stdin=subprocess.DEVNULL,
            start_new_session=True,
        )
    finally:
        if log_path:
            log.close()


def start_celery_worker(concurrency=2, log_path=None):
    cmd = [
        sys.executable, "-m", "celery", "-A", "proj", "worker",
        "-P", "prefork", "-c", str(concurrency), "-l", "info",
    ]  # fmt: skip
    return _spawn(cmd, log_path)


def start_burmese_worker(concurrency=2, extra_args=(), log_path=None):
    """Run `burmese -A proj worker -c N` (implemented in Task 13)."""
    raise NotImplementedError("burmese worker lands in Task 13")


def stop_worker(proc, timeout=10):
    if proc.poll() is not None:
        return
    proc.send_signal(signal.SIGTERM)
    try:
        proc.wait(timeout=timeout)
    except subprocess.TimeoutExpired:
        try:
            os.killpg(proc.pid, signal.SIGKILL)  # whole group: pool children too
        except ProcessLookupError:
            pass
        proc.wait()
