import base64
import functools
import json
import pathlib
import uuid
from concurrent.futures import ThreadPoolExecutor
from datetime import UTC, date, datetime, time
from decimal import Decimal
from uuid import UUID

import pytest
from kombu.utils import json as kombu_json

from burmese import _native

FIXTURES = pathlib.Path(__file__).parent.parent / "crates/burmese-core/tests/fixtures"


def job(name, args, retries=0, kwargs=None, task_id=None):
    task_id = task_id or str(uuid.uuid4())
    return {
        "id": task_id,
        "task": name,
        "args": list(args),
        "kwargs": kwargs or {},
        "request": {
            "id": task_id,
            "task": name,
            "root_id": task_id,
            "parent_id": None,
            "group": None,
            "retries": retries,
            "eta": None,
            "expires": None,
            "timelimit": None,
            "origin": None,
            "delivery_info": {
                "exchange": "",
                "routing_key": "celery",
                "priority": 0,
                "redelivered": False,
            },
            "reply_to": None,
            "correlation_id": None,
            "hostname": "burmese@test",
            "callbacks": None,
            "errbacks": None,
            "chain": None,
            "chord": None,
        },
    }


@functools.cache
def app():
    from burmese._app import load_app

    return load_app("proj.celery:app")


def run(name, args, retries=0, **kw):
    from burmese._child.runner import execute

    return execute(app(), job(name, args, retries, **kw))


def test_load_app(django_app):
    assert app() is django_app
    assert "sampleapp.tasks.add" in app().tasks


def test_success(django_app):
    o = run("sampleapp.tasks.add", [2, 3])
    assert o["state"] == "SUCCESS" and o["result"] == 5
    assert o["exception"] is None and o["traceback"] is None


def test_failure_shape(django_app):
    o = run("sampleapp.tasks.boom", ["kaboom"])
    assert o["state"] == "FAILURE"
    assert o["exception"] == {
        "exc_type": "ValueError",
        "exc_message": ["kaboom"],
        "exc_module": "builtins",
    }
    assert o["result"] is None
    assert "Traceback" in o["traceback"] and "ValueError: kaboom" in o["traceback"]


def test_retry_publishes_and_reports(django_app, redis_client):
    o = run("sampleapp.tasks.retry_then_succeed", [], retries=0)
    assert o["state"] == "RETRY"
    assert redis_client.llen("celery") == 1  # Celery republished the retry
    assert o["exception"]["exc_module"] == "celery.exceptions"
    assert o["exception"]["exc_type"] == "Retry"
    assert "Retry in 1s" in o["traceback"]


def test_retry_reports_wrapped_exc(django_app, redis_client):
    o = run("sampleapp.tasks.always_retry", [])
    assert o["state"] == "RETRY"
    assert o["exception"] == {
        "exc_type": "RuntimeError",
        "exc_message": ["nope"],
        "exc_module": "builtins",
    }


def _hooks(redis_client, task_id):
    return [h.decode() for h in redis_client.lrange(f"testapp:hooks:{task_id}", 0, -1)]


def test_hooks(django_app, redis_client):
    tid = str(uuid.uuid4())
    o = run("sampleapp.tasks.hooked", [7], task_id=tid)
    assert o["state"] == "SUCCESS" and o["result"] == 7
    assert _hooks(redis_client, tid) == ["before_start", "on_success", "after_return"]

    tid = str(uuid.uuid4())
    o = run("sampleapp.tasks.hooked", [], task_id=tid)  # missing arg -> TypeError
    assert o["state"] == "FAILURE" and o["exception"]["exc_type"] == "TypeError"
    assert _hooks(redis_client, tid) == ["before_start", "on_failure", "after_return"]


def test_unencodable_result(django_app):
    o = run("sampleapp.tasks.unencodable", [])
    assert o["state"] == "FAILURE"
    assert o["result"] is None
    assert o["exception"]["exc_type"] == "EncodeError"
    assert o["exception"]["exc_module"] == "kombu.exceptions"


def test_unknown_task(django_app):
    o = run("nope.missing", [])
    assert o["state"] == "FAILURE" and o["traceback"] is None
    assert o["exception"] == {
        "exc_type": "NotRegistered",
        "exc_message": ["nope.missing"],
        "exc_module": "celery.exceptions",
    }


def test_request_context_cleared(django_app):
    from sampleapp.tasks import whoami

    run("sampleapp.tasks.whoami", [0])
    assert whoami.request.id is None


def test_concurrent_requests_isolated(django_app):
    a, b = str(uuid.uuid4()), str(uuid.uuid4())
    app()  # load before the threads start
    with ThreadPoolExecutor(2) as pool:
        fa = pool.submit(run, "sampleapp.tasks.whoami", [0.3], 0, task_id=a)
        fb = pool.submit(run, "sampleapp.tasks.whoami", [0.3], 1, task_id=b)
        oa, ob = fa.result(), fb.result()
    assert oa["result"] == [a, 0]
    assert ob["result"] == [b, 1]


SPECIAL = {
    "dt": datetime(2026, 1, 2, 3, 4, 5, tzinfo=UTC),
    "d": Decimal("1.50"),
    "u": UUID(int=1),
    "s": "ünïcødé 🐍" * 50000,
}


def test_special_types_roundtrip():
    v = dict(SPECIAL, day=date(2026, 1, 2), t=time(3, 4, 5, 6), naive=datetime(2026, 1, 2))
    assert _native.loads(_native.dumps(v)) == v


def test_dumps_is_kombu_compatible():
    v = dict(SPECIAL, day=date(2026, 1, 2), t=time(3, 4, 5), n=[1, 2.5, None, True, "x"])
    assert kombu_json.loads(_native.dumps(v)) == v
    assert _native.loads(kombu_json.dumps(v).encode()) == v
    assert json.loads(_native.dumps({"dt": SPECIAL["dt"]}))["dt"] == {
        "__type__": "datetime",
        "__value__": "2026-01-02T03:04:05+00:00",
    }


def test_plain_json_values():
    v = {"a": [1, -2, 2**63 - 1, 2**64 - 1, 1.5, None, True, False], "b": {"c": ""}}
    assert _native.loads(_native.dumps(v)) == v
    out = _native.loads(_native.dumps((1, 2)))
    assert out == [1, 2]
    assert type(_native.loads(b"true")) is bool
    assert list(_native.loads(_native.dumps({"z": 1, "a": 2}))) == ["z", "a"]


@pytest.mark.parametrize("bad", [{1, 2}, object(), {1: "x"}, 2**70, float("nan")])
def test_dumps_rejects_unsupported(bad):
    with pytest.raises(_native.EncodeError):
        _native.dumps(bad)
    assert issubclass(_native.EncodeError, TypeError)


@pytest.mark.parametrize("version", ["celery-5.3", "celery-5.7"])
def test_loads_matches_types_fixture(version):
    msg = json.loads((FIXTURES / version / "messages/types.json").read_text())
    body = base64.b64decode(msg["body"])
    args, kwargs, embed = _native.loads(body)
    expected = {
        "dt": datetime(2026, 1, 2, 3, 4, 5, tzinfo=UTC),
        "d": Decimal("1.50"),
        "u": UUID(int=1),
        "s": "ünïcødé 🐍",
    }
    assert args == [expected]
    assert (args, kwargs, embed) == tuple(kombu_json.loads(body))
