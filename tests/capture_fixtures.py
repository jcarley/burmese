"""Capture golden wire fixtures from a real Celery worker.

Usage: python tests/capture_fixtures.py --out crates/burmese-core/tests/fixtures/celery-5.7

Run with the interpreter of the Celery version being captured. Messages are the
exact strings Redis holds (LRANGE); results are the exact GET values. Nothing is
re-serialized, except `messages/retry.json`, which only exists inside the
`unacked` hash and is therefore re-serialized (see fixtures/README.md).
"""

import argparse
import json
import os
import sys
import tempfile
import time
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from pathlib import Path
from uuid import UUID

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))
from workers import APP_DIR, start_celery_worker, stop_worker, wait_for  # noqa: E402

REDIS_URL = os.environ.get("BURMESE_TEST_REDIS_URL", "redis://localhost:6379/15")
os.environ["BURMESE_TEST_REDIS_URL"] = REDIS_URL
sys.path.insert(0, str(APP_DIR))
os.environ["DJANGO_SETTINGS_MODULE"] = "proj.settings"

import django  # noqa: E402

django.setup()
import redis  # noqa: E402
from celery_peer.celery import app  # noqa: E402 - real Celery records the fixtures
from celery_peer import tasks  # noqa: E402

r = redis.Redis.from_url(REDIS_URL)


def tid(n):
    return f"00000000-0000-4000-8000-{n:012d}"


def write(path, raw):
    path.parent.mkdir(parents=True, exist_ok=True)
    if isinstance(raw, str):
        raw = raw.encode()
    path.write_bytes(raw)


def capture_message(out, case, queue=b"celery"):
    """Save the single message sitting in `queue` (exact LRANGE bytes)."""
    items = r.lrange(queue, 0, -1)
    assert len(items) == 1, (queue, items)
    write(out / "messages" / f"{case}.json", items[0])
    return items[0]


def result_key(task_id):
    return f"celery-task-meta-{task_id}"


class Worker:
    def __init__(self, tmp, name):
        self.log = Path(tmp) / f"{name}.log"
        self.proc = start_celery_worker(concurrency=2, log_path=self.log)

        def ready():
            if self.proc.poll() is not None:
                raise RuntimeError(self.log.read_text())
            return " ready." in self.log.read_text(errors="replace")

        wait_for(ready, timeout=60)
        # macOS pool children are spawned; a task delivered right after " ready."
        # can hit a child that has not finished initialising (_loc unpacked empty).
        time.sleep(2)

    def stop(self):
        stop_worker(self.proc)


def wait_result(task_id, timeout=30):
    box = {}

    def pred():
        v = r.get(result_key(task_id))
        if v is None:
            return False
        box["v"] = v
        return True

    wait_for(pred, timeout=timeout)
    return box["v"]


def run_case(out, tmp, case, publish, *, result=True, queue=b"celery"):
    r.flushdb()
    task_id = publish()
    capture_message(out, case, queue)
    if result:
        w = Worker(tmp, case)
        try:
            write(out / "results" / f"{case}.json", wait_result(task_id))
        finally:
            w.stop()


def capture_unacked(out, tmp):
    """A live worker holds the countdown message in `unacked`."""
    r.flushdb()
    tasks.add.apply_async((1, 1), countdown=30, task_id=tid(10))
    w = Worker(tmp, "unacked")
    try:
        wait_for(lambda: r.hlen("unacked") == 1)
        (tag,) = r.hkeys("unacked")
        write(out / "unacked.json", r.hget("unacked", tag))
    finally:
        w.stop()


def capture_retry(out, tmp):
    """always_retry republishes with countdown=1; poll fast between attempts."""
    r.flushdb()
    w = Worker(tmp, "retry")  # start first: it would finish the retries before we poll
    seen = {}
    try:
        task_id = tasks.always_retry.apply_async(task_id=tid(7)).id
        deadline = time.monotonic() + 30
        while time.monotonic() < deadline and "final" not in seen:
            if "msg" not in seen:
                for v in r.hgetall("unacked").values():
                    msg = json.loads(v)[0]
                    if msg["headers"].get("retries") == 1:
                        seen["msg"] = json.dumps(msg)
                        seen["unacked"] = v
            v = r.get(result_key(task_id))
            if v is not None:
                status = json.loads(v)["status"]
                if status == "RETRY" and "state" not in seen:
                    seen["state"] = v
                if status == "FAILURE":
                    seen["final"] = v
            if "final" in seen and {"msg", "state"} <= set(seen):
                break
            time.sleep(0.01)
        missing = {"msg", "state", "final"} - set(seen)
        assert not missing, f"retry capture missing {missing}"
    finally:
        w.stop()
    write(out / "messages" / "retry.json", seen["msg"])
    write(out / "retry_unacked.json", seen["unacked"])
    write(out / "results" / "retry_state.json", seen["state"])
    write(out / "results" / "retry.json", seen["final"])


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--out", required=True, type=Path)
    out = ap.parse_args().out.resolve()
    tmp = tempfile.mkdtemp(prefix="burmese-fixtures-")

    run_case(out, tmp, "add", lambda: tasks.add.apply_async((2, 3), task_id=tid(1)).id)
    run_case(out, tmp, "boom", lambda: tasks.boom.apply_async(("kaboom",), task_id=tid(2)).id)
    run_case(
        out, tmp, "countdown",
        lambda: tasks.add.apply_async((1, 1), countdown=30, task_id=tid(3)).id,
        result=False,
    )  # fmt: skip
    run_case(
        out, tmp, "expires",
        lambda: tasks.add.apply_async((1, 1), expires=60, task_id=tid(4)).id,
        result=False,
    )  # fmt: skip
    run_case(
        out, tmp, "priority",
        lambda: tasks.add.apply_async((1, 1), priority=6, task_id=tid(5)).id,
        result=False, queue=b"celery\x06\x166",
    )  # fmt: skip
    run_case(
        out, tmp, "types",
        lambda: tasks.echo.apply_async(
            ({
                "dt": datetime(2026, 1, 2, 3, 4, 5, tzinfo=UTC),
                "d": Decimal("1.50"),
                "u": UUID(int=1),
                "s": "ünïcødé 🐍",
            },),
            task_id=tid(6),
        ).id,
    )  # fmt: skip
    run_case(
        out, tmp, "revoked",
        lambda: tasks.add.apply_async(
            (1, 1), expires=datetime.now(UTC) - timedelta(seconds=1), task_id=tid(8)
        ).id,
    )  # fmt: skip
    run_case(out, tmp, "unknown", lambda: app.send_task("nope.missing", task_id=tid(9)).id)
    capture_unacked(out, tmp)
    capture_retry(out, tmp)

    r.flushdb()
    print("captured into", out)


if __name__ == "__main__":
    main()
