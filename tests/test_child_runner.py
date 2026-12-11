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
from conftest import needs_celery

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


@pytest.fixture(autouse=True)
def worker_process_state():
    # load_app sets the process-global task_join_will_block, as a worker
    # process would. Keep it on for these tests (app() is cached, so load_app
    # runs once) and off for the rest of the session, whose tests call .get().
    from burmese import _state

    _state._set_task_join_will_block(True)
    yield
    _state._set_task_join_will_block(False)


@functools.cache
def app():
    from burmese._app import load_app

    return load_app("proj.celery:app")


def run(name, args, retries=0, **kw):
    from burmese._child.runner import execute

    return execute(app(), job(name, args, retries, **kw))


def test_load_app(django_app):
    from burmese import _state
    from burmese._app import load_app

    _state._set_task_join_will_block(False)
    assert load_app("proj.celery:app") is django_app
    assert "sampleapp.tasks.add" in django_app.tasks
    assert _state.task_join_will_block()


def test_load_celery_app(celery_peer_app):
    from celery._state import _set_task_join_will_block, task_join_will_block
    from celery.app.task import Task

    from burmese._app import load_app

    _set_task_join_will_block(False)
    try:
        assert load_app("celery_peer") is celery_peer_app
        assert "sampleapp.tasks.add" in celery_peer_app.tasks
        assert task_join_will_block() and Task._stackprotected
    finally:
        _set_task_join_will_block(False)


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
    tid = str(uuid.uuid4())
    o = run("sampleapp.tasks.retry_then_succeed", [], retries=0, task_id=tid)
    assert o["state"] == "RETRY"
    assert redis_client.llen("celery") == 1  # Celery republished the retry
    headers = json.loads(redis_client.lindex("celery", 0))["headers"]
    assert headers["id"] == tid and headers["retries"] == 1
    assert headers["task"] == "sampleapp.tasks.retry_then_succeed"
    assert headers["root_id"] == tid and headers["eta"] is not None
    # Like a Celery worker process (task_join_will_block), publishing from inside
    # a task must not subscribe to the result channel.
    assert redis_client.pubsub_numsub(f"celery-task-meta-{tid}")[0][1] == 0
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


def test_custom_call_keeps_request_context(django_app, redis_client):
    # A base class whose __call__ calls super() must still see the job's request
    # (Celery's worker installs stack protection for this).
    tid = str(uuid.uuid4())
    o = run("sampleapp.tasks.custom_call", [False], retries=2, task_id=tid)
    assert o["state"] == "SUCCESS" and o["result"] == [tid, 2]

    tid = str(uuid.uuid4())
    o = run("sampleapp.tasks.custom_call", [True], task_id=tid)
    assert o["state"] == "RETRY"
    assert redis_client.llen("celery") == 1
    headers = json.loads(redis_client.lindex("celery", 0))["headers"]
    assert headers["id"] == tid and headers["retries"] == 1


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


@functools.cache
def extra_tasks():
    from sampleapp.tasks import HookedTask

    class RaisingHooks(HookedTask):
        def on_success(self, retval, task_id, args, kwargs):
            super().on_success(retval, task_id, args, kwargs)
            raise RuntimeError("on_success broke")

        def after_return(self, *args):
            super().after_return(*args)
            raise RuntimeError("after_return broke")

    a = app()

    @a.task(base=RaisingHooks, name="tests.raising_hooks")
    def raising_hooks(x):
        return x

    @a.task(base=HookedTask, bind=True, name="tests.hooked_retry", max_retries=3)
    def hooked_retry(self):
        raise self.retry(countdown=60)


def test_hook_errors_are_logged_not_fatal(django_app, redis_client, caplog):
    extra_tasks()
    tid = str(uuid.uuid4())
    o = run("tests.raising_hooks", [3], task_id=tid)
    assert o["state"] == "SUCCESS" and o["result"] == 3 and o["exception"] is None
    assert _hooks(redis_client, tid) == ["before_start", "on_success", "after_return"]
    assert "on_success broke" in caplog.text and "after_return broke" in caplog.text


def test_memory_error_in_hook_propagates(django_app):
    from burmese import _state
    from burmese._child.runner import execute

    def on_success(*args):
        raise MemoryError

    task = app().tasks["sampleapp.tasks.add"]
    task.on_success = on_success  # instance attribute, removed below
    try:
        with pytest.raises(MemoryError):
            execute(app(), job("sampleapp.tasks.add", [1, 2]))
    finally:
        del task.on_success
    assert task.request.id is None and _state.get_current_task() is None


def test_retry_hooks(django_app, redis_client):
    extra_tasks()
    tid = str(uuid.uuid4())
    o = run("tests.hooked_retry", [], task_id=tid)
    assert o["state"] == "RETRY"
    assert _hooks(redis_client, tid) == ["before_start", "on_retry", "after_return"]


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


@needs_celery
def test_dumps_is_kombu_compatible():
    from kombu.utils import json as kombu_json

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


def nested(n, leaf=0):
    v = leaf
    for _ in range(n):
        v = [v]
    return v


def test_dumps_depth_matches_loads():
    # Whatever dumps accepts, loads (and the Rust side) can parse back, even
    # embedded two levels deeper (an argument inside the [args, kwargs, embed] body).
    for ok in (nested(125), nested(123, UUID(int=1)), nested(124, Decimal(1))):
        assert _native.loads(_native.dumps(ok)) == ok
        body = b"[[" + _native.dumps(ok) + b"], {}, {}]"
        assert _native.loads(body) == [[ok], {}, {}]
    for too_deep in (nested(126), nested(124, UUID(int=1)), nested(125, Decimal(1))):
        with pytest.raises(_native.EncodeError):
            _native.dumps(too_deep)
    circular = []
    circular.append(circular)
    with pytest.raises(_native.EncodeError):
        _native.dumps(circular)


@pytest.mark.parametrize("bad", [{1, 2}, object(), {1: "x"}, 2**70, float("nan")])
def test_dumps_rejects_unsupported(bad):
    with pytest.raises(_native.EncodeError):
        _native.dumps(bad)
    assert issubclass(_native.EncodeError, TypeError)


@needs_celery
@pytest.mark.parametrize("version", ["celery-5.3", "celery-5.7"])
def test_loads_matches_types_fixture(version):
    from kombu.utils import json as kombu_json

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


def test_task_options_resolves_celery_attributes(django_app):
    from sampleapp import tasks  # noqa: F401 - registers the tasks

    from burmese._app import task_options

    opts = task_options(django_app)
    assert opts["sampleapp.tasks.add"] == {
        "acks_late": False,
        "reject_on_worker_lost": False,
        "acks_on_failure": True,
        "acks_on_timeout": True,
        "ignore_result": False,
        "store_errors_even_if_ignored": False,
        "track_started": False,
        "time_limit": None,
        "soft_time_limit": None,
        "rate_limit": None,
    }
    assert opts["sampleapp.tasks.rate_limited"]["rate_limit"] == 1.0
    late = opts["sampleapp.tasks.late_dies_once"]
    assert late["acks_late"] is True and late["reject_on_worker_lost"] is True


def test_ignore_outcome(django_app, redis_client):
    o = run("sampleapp.tasks.ignores", [])
    assert o["state"] == "IGNORED"


def test_reject_outcome(django_app, redis_client):
    o = run("sampleapp.tasks.rejects", [])
    assert o["state"] == "REJECTED" and o["requeue"] is False
    assert o["exception"]["exc_type"] == "Reject"
    o = run("sampleapp.tasks.late_rejects_once", [])
    assert o["state"] == "REJECTED" and o["requeue"] is True


# -- Burmese apps (no Celery in the path) -------------------------------------


@functools.cache
def native_app():
    from burmese import Celery
    from burmese.exceptions import Ignore, Reject

    from conftest import REDIS_URL

    app = Celery("native", broker=REDIS_URL, backend=REDIS_URL, set_as_current=False)

    @app.task(name="native.add")
    def add(x, y):
        return x + y

    @app.task(name="native.boom")
    def boom(msg):
        raise ValueError(msg)

    @app.task(name="native.retry_once", bind=True)
    def retry_once(self):
        if self.request.retries == 0:
            raise self.retry(countdown=5)
        return "retried"

    @app.task(name="native.rejects")
    def rejects():
        raise Reject("no", requeue=True)

    @app.task(name="native.ignores")
    def ignores():
        raise Ignore()

    @app.task(name="native.opts", acks_late=True, rate_limit="6/m", time_limit=9, soft_time_limit=4,
              track_started=True)
    def opts():
        pass

    return app


def run_native(name, args, **kw):
    from burmese._child.runner import execute

    return execute(native_app(), job(name, args, **kw))


def test_burmese_app_success_failure_retry(redis_client):
    o = run_native("native.add", [2, 3])
    assert o["state"] == "SUCCESS" and o["result"] == 5
    o = run_native("native.boom", ["kaboom"])
    assert o["state"] == "FAILURE"
    assert o["exception"] == {"exc_type": "ValueError", "exc_message": ["kaboom"], "exc_module": "builtins"}
    assert "ValueError: kaboom" in o["traceback"]
    tid = str(uuid.uuid4())
    o = run_native("native.retry_once", [], task_id=tid)
    assert o["state"] == "RETRY"
    headers = json.loads(redis_client.lindex("celery", 0))["headers"]
    assert headers["id"] == tid and headers["retries"] == 1 and headers["parent_id"] == tid


def test_burmese_app_reject_ignore():
    o = run_native("native.rejects", [])
    assert o["state"] == "REJECTED" and o["requeue"] is True
    assert run_native("native.ignores", [])["state"] == "IGNORED"


def test_burmese_app_unknown_task():
    o = run_native("native.nope", [])
    assert o["state"] == "FAILURE"
    assert o["exception"]["exc_type"] == "NotRegistered"
    assert o["exception"]["exc_module"] == "celery.exceptions"


def test_task_options_burmese_app():
    from burmese._app import task_options

    opts = task_options(native_app())["native.opts"]
    assert opts == {
        "acks_late": True, "reject_on_worker_lost": False, "acks_on_failure": True,
        "acks_on_timeout": True, "ignore_result": False, "store_errors_even_if_ignored": False,
        "track_started": True, "time_limit": 9.0, "soft_time_limit": 4.0, "rate_limit": 0.1,
    }
