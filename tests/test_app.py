"""``burmese.Celery``: tasks, publishing, routing, eager mode, autodiscovery."""

import base64
import json
import re
from datetime import UTC, datetime, timedelta

import pytest

from conftest import REDIS_URL


@pytest.fixture
def app(redis_client):
    from burmese import Celery

    app = Celery("t", broker=REDIS_URL, backend=REDIS_URL)

    @app.task
    def add(x, y):
        return x + y

    @app.task
    def boom():
        raise ValueError("bad")

    yield app
    # Leave Burmese's current app as the Django test app's (other tests use it).
    from burmese import _state

    _state._current_app = None


def _message(redis_client, queue="celery"):
    raw = redis_client.lindex(queue, 0)
    assert raw is not None, f"nothing in {queue}"
    msg = json.loads(raw)
    msg["decoded"] = json.loads(base64.b64decode(msg["body"]))
    return msg


def test_task_decorators_and_names(app):
    from burmese import Task, shared_task

    @app.task(bind=True, name="x.y")
    def bound(self):
        return self.name

    class Base(Task):
        custom = 1

    @app.task(base=Base)
    def based():
        pass

    @shared_task
    def shared():
        return "s"

    names = set(app.tasks)
    assert {"test_app.add", "x.y", "test_app.based", "test_app.shared"} <= names
    assert app.tasks["x.y"].run() == "x.y"
    assert app.tasks["test_app.based"].custom == 1
    assert shared() == "s" and shared.name == "test_app.shared"


def test_delay_publishes_celery_message(app, redis_client):
    r = app.tasks["test_app.add"].delay(2, 3)
    msg = _message(redis_client)
    assert msg["headers"]["task"] == "test_app.add"
    assert msg["headers"]["id"] == r.id == msg["headers"]["root_id"]
    assert msg["headers"]["argsrepr"] == "(2, 3)"
    assert msg["decoded"][:2] == [[2, 3], {}]
    assert msg["headers"]["origin"].startswith("gen")


def test_apply_async_options(app, redis_client):
    add = app.tasks["test_app.add"]
    before = datetime.now().astimezone()
    add.apply_async((1, 1), countdown=30)
    eta = datetime.fromisoformat(_message(redis_client)["headers"]["eta"])
    assert timedelta(seconds=29) < eta - before < timedelta(seconds=32)
    redis_client.delete("celery")

    add.apply_async((1, 1), expires=60)
    msg = _message(redis_client)
    assert 59000 <= int(msg["properties"]["expiration"]) <= 60000
    assert msg["headers"]["expires"]
    redis_client.delete("celery")

    add.apply_async((1, 1), priority=6)
    assert redis_client.llen("celery\x06\x166") == 1
    add.apply_async((1, 1), queue="other")
    assert _message(redis_client, "other")["properties"]["delivery_info"]["routing_key"] == "other"


def test_naive_eta_and_expires_sent_unchanged(app, redis_client):
    # Celery 5.7 writes a naive datetime as is; workers (its and ours) read it as UTC.
    app.conf.timezone = "America/Chicago"
    app.conf.enable_utc = False
    app.tasks["test_app.add"].apply_async(
        (1, 1), eta=datetime(2030, 1, 15, 12, 0), expires=datetime(2030, 1, 15, 13, 0)
    )
    msg = _message(redis_client)
    assert msg["headers"]["eta"] == "2030-01-15T12:00:00"
    assert msg["headers"]["expires"] == "2030-01-15T13:00:00"
    # Time left until expiry counts the naive value as UTC, as Celery's subtract_datetimes.
    left = (datetime(2030, 1, 15, 13, 0, tzinfo=UTC) - datetime.now(UTC)).total_seconds() * 1000
    assert abs(int(msg["properties"]["expiration"]) - left) < 60_000


def test_task_routes_forms(app, redis_client):
    def router(name, args, kwargs, options, task=None, **kw):
        return {"queue": "by_fn"} if name == "fn.task" else None

    app.conf.task_routes = [
        {"exact.task": {"queue": "exact"}, "glob.*": "globbed"},
        {re.compile(r"^re\..*"): {"queue": "regexed", "priority": 3}},
        router,
    ]
    for name in ("exact.task", "glob.thing", "re.x", "fn.task", "plain.task"):
        app.send_task(name)
    for queue in ("exact", "globbed", "by_fn", "celery"):
        assert redis_client.llen(queue) == 1, queue
    assert redis_client.llen("regexed\x06\x163") == 1
    app.send_task("glob.thing", queue="explicit")  # explicit wins
    assert redis_client.llen("explicit") == 1


def test_eager_mode(app, redis_client):
    app.conf.task_always_eager = True
    assert app.tasks["test_app.add"].delay(1, 2).get() == 3
    assert redis_client.llen("celery") == 0
    r = app.tasks["test_app.boom"].delay()
    assert r.failed() and isinstance(r.result, ValueError)
    app.conf.task_eager_propagates = True
    with pytest.raises(ValueError):
        app.tasks["test_app.boom"].delay()


def test_direct_call_and_apply(app):
    add, boom = app.tasks["test_app.add"], app.tasks["test_app.boom"]
    assert add(1, 2) == 3
    assert add.apply((2, 2)).get() == 4
    assert boom.apply().failed()


def test_autodiscover_packages(app, tmp_path, monkeypatch):
    pkg = tmp_path / "discovered_pkg"
    pkg.mkdir()
    (pkg / "__init__.py").write_text("")
    (pkg / "tasks.py").write_text(
        "from burmese import shared_task\n\n@shared_task\ndef found():\n    return 1\n"
    )
    (tmp_path / "no_tasks_pkg").mkdir()
    (tmp_path / "no_tasks_pkg" / "__init__.py").write_text("")
    monkeypatch.syspath_prepend(str(tmp_path))
    app.autodiscover_tasks(["discovered_pkg", "no_tasks_pkg"])
    assert "discovered_pkg.tasks.found" in app.tasks


def test_task_options_from_conf_and_annotations(redis_client):
    from burmese import Celery

    app = Celery("opts", broker=REDIS_URL, set_as_current=False)
    app.conf.task_acks_late = True
    app.conf.task_annotations = {"x.y": {"rate_limit": "10/s"}}

    @app.task(name="x.y")
    def t():
        pass

    @app.task(name="x.z", acks_late=False)
    def u():
        pass

    assert app.tasks["x.y"].acks_late is True
    assert app.tasks["x.y"].rate_limit == "10/s"
    assert app.tasks["x.z"].acks_late is False


def test_route_with_only_priority_uses_default_queue(app, redis_client):
    app.conf.task_routes = {"test_app.*": {"priority": 9}}
    app.tasks["test_app.add"].delay(1, 1)
    msg = _message(redis_client, "celery\x06\x169")
    assert msg["properties"]["delivery_info"]["routing_key"] == "celery"
    assert msg["properties"]["priority"] == 9


@pytest.mark.parametrize("eager", [False, True])
def test_unencodable_args_raise_encode_error(app, eager):
    # kombu's EncodeError, as Celery raises from .delay(); nothing is published.
    from burmese.exceptions import EncodeError

    app.conf.task_always_eager = eager
    with pytest.raises(EncodeError):
        app.tasks["test_app.add"].delay(object(), 1)


@pytest.mark.parametrize("eager", [False, True])
def test_wrong_arguments_raise_before_publishing(app, redis_client, eager):
    # Celery's typing check (Task.typing, default app.strict_typing=True).
    app.conf.task_always_eager = eager

    @app.task(name="t.typed")
    def typed(x, y=1):
        return x + y

    @app.task(name="t.bound_typed", bind=True)
    def bound_typed(self, x):
        return x

    for call in (lambda: typed.delay(), lambda: typed.delay(1, 2, 3),
                 lambda: typed.delay(1, z=2), lambda: bound_typed.delay()):
        with pytest.raises(TypeError):
            call()
    assert redis_client.llen("celery") == 0
    typed.delay(1, y=2)
    bound_typed.delay(1)


def test_typing_off_publishes_anything(redis_client):
    from burmese import Celery

    from conftest import REDIS_URL

    loose = Celery("loose", broker=REDIS_URL, set_as_current=False, strict_typing=False)

    @loose.task(name="t.loose")
    def f(x):
        return x

    f.delay()
    app2 = Celery("strict", broker=REDIS_URL, set_as_current=False)
    h = app2.task(name="t.untyped2", typing=False)(lambda x: x)
    h.delay()
    assert redis_client.llen("celery") == 2
