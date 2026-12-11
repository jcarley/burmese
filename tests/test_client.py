"""``_native.Client`` and the per-process client (``burmese._client``)."""

import json
import os
import signal
import threading
import time
import types
import uuid

import pytest

from conftest import REDIS_URL


def _conf(**kw):
    """The attributes ``burmese.cli.redis_config`` reads, with Celery's defaults."""
    base = dict(
        broker_url=REDIS_URL,
        result_backend=REDIS_URL,
        broker_transport_options={},
        task_default_queue="celery",
        redis_socket_timeout=120.0,
        redis_socket_connect_timeout=None,
        result_expires=86400,
    )
    base.update(kw)
    return types.SimpleNamespace(**base)


def _task(task_id, **kw):
    return {
        "id": task_id,
        "task": "t.add",
        "args": [2, 3],
        "kwargs": {},
        "queue": "celery",
        "root_id": task_id,
        "argsrepr": "(2, 3)",
        "kwargsrepr": "{}",
        "origin": "gen1@host",
        "reply_to": str(uuid.uuid4()),
        **kw,
    }


def _store(redis_client, task_id, status="SUCCESS", result=5):
    meta = {"status": status, "result": result, "traceback": None, "children": [],
            "date_done": "2026-12-11T00:00:00", "task_id": task_id}
    redis_client.set(f"celery-task-meta-{task_id}", json.dumps(meta))
    redis_client.publish(f"celery-task-meta-{task_id}", json.dumps(meta))


def test_send_then_peek_matches_celery_shape(redis_client):
    from burmese._client import client_for

    client_for(_conf()).send(_task("a1"))
    msg = json.loads(redis_client.lindex("celery", 0))
    assert msg["headers"]["id"] == "a1"
    assert msg["headers"]["argsrepr"] == "(2, 3)"
    assert {"lang", "root_id", "parent_id", "timelimit", "stamps"} <= msg["headers"].keys()
    assert msg["properties"]["delivery_info"]["routing_key"] == "celery"


def test_wait_returns_stored_meta(redis_client):
    from burmese._client import client_for

    client = client_for(_conf())
    threading.Timer(0.2, _store, (redis_client, "w1")).start()
    meta = client.wait("w1", 5)
    assert meta["status"] == "SUCCESS" and meta["result"] == 5


def test_wait_timeout_returns_none(redis_client):
    from burmese._client import client_for

    assert client_for(_conf()).wait("never", 0.3) is None


def test_get_is_interruptible(redis_client):
    from burmese._client import client_for

    client = client_for(_conf())
    threading.Timer(0.3, os.kill, (os.getpid(), signal.SIGINT)).start()
    t0 = time.monotonic()
    with pytest.raises(KeyboardInterrupt):
        client.wait("never", 30)
    assert time.monotonic() - t0 < 2


# Forking a threaded process is the case under test (gunicorn --preload does it).
@pytest.mark.filterwarnings("ignore:This process .* is multi-threaded:DeprecationWarning")
def test_client_recreated_after_fork(redis_client):
    from burmese._client import client_for

    conf = _conf()
    parent = client_for(conf)
    parent.wait("x", 0.05)
    _store(redis_client, "f1")
    pid = os.fork()
    if pid == 0:  # child: exit code says what went wrong
        code = 1
        try:
            child = client_for(conf)
            code = 2 if child is parent else (0 if child.wait("f1", 2)["result"] == 5 else 3)
        finally:
            os._exit(code)
    _, status = os.waitpid(pid, 0)
    assert os.WEXITSTATUS(status) == 0
