"""Soft time limits: ``SoftTimeLimitExceeded`` raised in the task's thread.

- On the main thread (``--threads 1``): SIGALRM, as Celery prefork's signal,
  so a task blocked in ``time.sleep`` or a socket call is interrupted too.
- On other threads: ``PyThreadState_SetAsyncExc``. It lands only when the
  thread runs Python bytecode: a task blocked in a C call gets it when the
  call returns. The hard limit (the supervisor kills the process) is the
  backstop.

The hard limit isn't here: Python can't stop a thread, so the supervisor owns it.
"""

from __future__ import annotations

import ctypes
import logging
import signal
import threading
from collections.abc import Iterator
from contextlib import contextmanager

from burmese.exceptions import SoftTimeLimitExceeded

logger = logging.getLogger(__name__)

_set_async_exc = ctypes.pythonapi.PyThreadState_SetAsyncExc


def _warn(seconds: float, task_name: str, task_id: str) -> None:
    # Celery's wording (Request.on_timeout).
    logger.warning("Soft time limit (%ss) exceeded for %s[%s]", seconds, task_name, task_id)


@contextmanager
def soft_limit(
    seconds: float | None, task_name: str, task_id: str, exc: type = SoftTimeLimitExceeded
) -> Iterator[None]:
    """Raise ``exc`` (the app's ``SoftTimeLimitExceeded``) in this thread after ``seconds``."""
    if not seconds:
        yield
    elif threading.current_thread() is threading.main_thread():
        with _alarm(seconds, task_name, task_id, exc):
            yield
    else:
        with _async_exc(seconds, task_name, task_id, exc):
            yield


@contextmanager
def _alarm(seconds: float, task_name: str, task_id: str, exc: type) -> Iterator[None]:
    armed = True

    def on_alarm(signum, frame):
        if armed:  # a late alarm after the job ended is dropped
            _warn(seconds, task_name, task_id)
            raise exc()

    previous = signal.signal(signal.SIGALRM, on_alarm)
    signal.setitimer(signal.ITIMER_REAL, seconds)
    try:
        yield
    finally:
        armed = False
        signal.setitimer(signal.ITIMER_REAL, 0)
        signal.signal(signal.SIGALRM, previous)


@contextmanager
def _async_exc(seconds: float, task_name: str, task_id: str, exc: type) -> Iterator[None]:
    ident = threading.get_ident()
    lock = threading.Lock()
    done = False

    def fire() -> None:
        with lock:
            if done:
                return
            _warn(seconds, task_name, task_id)
            _set_async_exc(ctypes.c_ulong(ident), ctypes.py_object(exc))

    timer = threading.Timer(seconds, fire)
    timer.daemon = True
    timer.start()
    try:
        yield
    finally:
        with lock:
            done = True
        timer.cancel()
        # A limit that fired as the job ended must not hit the thread's next job.
        _set_async_exc(ctypes.c_ulong(ident), None)
