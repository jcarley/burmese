"""Soft time limits in the child (no worker needed)."""

import threading
import time

import pytest
from burmese.exceptions import SoftTimeLimitExceeded

from burmese._child.limits import soft_limit


def _in_thread(fn):
    """Run ``fn`` in a new thread; return what it returned or raised."""
    out = {}

    def target():
        try:
            out["value"] = fn()
        except BaseException as e:  # noqa: BLE001
            out["error"] = e

    t = threading.Thread(target=target)
    t.start()
    t.join(10)
    assert not t.is_alive(), "thread never finished"
    return out


def _busy(seconds):
    end = time.monotonic() + seconds
    while time.monotonic() < end:
        pass


def test_soft_limit_main_thread_interrupts_sleep():
    start = time.monotonic()
    with pytest.raises(SoftTimeLimitExceeded):
        with soft_limit(0.2, "t", "id"):
            time.sleep(5)
    assert time.monotonic() - start < 1


def test_soft_limit_thread_interrupts_cpu_loop():
    def job():
        with soft_limit(0.2, "t", "id"):
            _busy(5)

    out = _in_thread(job)
    assert isinstance(out.get("error"), SoftTimeLimitExceeded), out


def test_soft_limit_does_not_leak_into_next_job():
    def jobs():
        for _ in range(3000):
            try:
                with soft_limit(0.001, "t", "id"):
                    _busy(0.001)
            except SoftTimeLimitExceeded:
                pass
        _busy(0.3)  # the next job, with no limit
        return "clean"

    out = _in_thread(jobs)
    assert out == {"value": "clean"}, out


def test_no_limit_is_noop():
    with soft_limit(None, "t", "id"):
        time.sleep(0.05)


def test_soft_limit_raises_burmese_class_for_burmese_app():
    import burmese.exceptions

    def job():
        with soft_limit(0.2, "t", "id", exc=burmese.exceptions.SoftTimeLimitExceeded):
            _busy(5)

    out = _in_thread(job)
    assert type(out.get("error")) is burmese.exceptions.SoftTimeLimitExceeded
