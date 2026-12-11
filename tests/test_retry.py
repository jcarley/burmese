"""``Task.retry`` and autoretry: Celery's semantics, publishing through Rust."""

import base64
import json
from datetime import datetime, timedelta
from pathlib import Path

import pytest

from conftest import REDIS_URL

FIXTURE = Path(__file__).resolve().parent.parent / "crates/burmese-core/tests/fixtures/celery-5.7/messages/retry.json"


@pytest.fixture
def app(redis_client):
    from burmese import Celery

    return Celery("rt", broker=REDIS_URL, backend=REDIS_URL, set_as_current=False)


def _in_request(task, **request):
    """Push a worker-style request (as the runner does) around a call."""
    from burmese import _state

    base = dict(id="X", retries=0, root_id="R", args=[1], kwargs={}, called_directly=False,
                delivery_info={"exchange": "", "routing_key": "celery", "priority": 0},
                timelimit=[None, None], origin="gen1@host", reply_to="reply")
    base.update(request)
    _state.push_task(task)
    task.push_request(**base)
    return task


def _pop(task):
    from burmese import _state

    task.pop_request()
    _state.pop_task()


def test_retry_republishes_like_celery(app, redis_client):
    from burmese.exceptions import Retry

    @app.task(bind=True)
    def flaky(self, x):
        raise self.retry(countdown=1)

    t = _in_request(app.tasks["test_retry.flaky"])
    try:
        before = datetime.now().astimezone()
        with pytest.raises(Retry):
            t.run(1)
    finally:
        _pop(t)
    msg = json.loads(redis_client.lindex("celery", 0))
    h = msg["headers"]
    assert (h["id"], h["retries"], h["parent_id"], h["root_id"]) == ("X", 1, "X", "R")
    assert timedelta(0) < datetime.fromisoformat(h["eta"]) - before < timedelta(seconds=3)
    assert json.loads(base64.b64decode(msg["body"]))[:2] == [[1], {}]
    want = json.loads(FIXTURE.read_text())
    assert h.keys() == want["headers"].keys()
    assert msg["properties"].keys() == want["properties"].keys()
    assert msg["properties"]["origin"] == "gen1@host"


def test_retry_max_exceeded_raises_exc(app):
    @app.task(bind=True, max_retries=2)
    def t(self):
        raise self.retry(exc=KeyError("k"), countdown=1)

    task = _in_request(app.tasks["test_retry.t"], retries=2)
    try:
        with pytest.raises(KeyError):
            task.run()
    finally:
        _pop(task)


def test_retry_max_exceeded_without_exc(app):
    from burmese.exceptions import MaxRetriesExceededError

    @app.task(bind=True, max_retries=0)
    def t0(self):
        raise self.retry(countdown=1)

    task = _in_request(app.tasks["test_retry.t0"])
    try:
        with pytest.raises(MaxRetriesExceededError):
            task.run()
    finally:
        _pop(task)


def test_retry_throw_false_returns(app, redis_client):
    from burmese.exceptions import Retry

    @app.task(bind=True)
    def soft(self):
        return self.retry(countdown=1, throw=False)

    task = _in_request(app.tasks["test_retry.soft"])
    try:
        assert isinstance(task.run(), Retry)
    finally:
        _pop(task)
    assert redis_client.llen("celery") == 1


def test_retry_called_directly_raises(app):
    from burmese.exceptions import Retry

    @app.task(bind=True)
    def direct(self):
        raise self.retry(countdown=1)

    with pytest.raises(Retry):
        app.tasks["test_retry.direct"]()


@pytest.mark.parametrize("retries", [0, 1, 3, 9])
def test_autoretry_backoff_and_jitter(app, redis_client, retries):
    from burmese.exceptions import Retry

    @app.task(autoretry_for=(ValueError,), retry_backoff=2, retry_jitter=False, max_retries=None)
    def auto():
        raise ValueError("again")

    task = _in_request(app.tasks["test_retry.auto"], retries=retries, args=[])
    try:
        before = datetime.now().astimezone()
        with pytest.raises(Retry) as ei:
            task.run()
    finally:
        _pop(task)
    want = min(2 * 2**retries, 600)
    assert ei.value.when == want
    eta = datetime.fromisoformat(json.loads(redis_client.lindex("celery", 0))["headers"]["eta"])
    assert abs((eta - before).total_seconds() - want) < 2


def test_eager_retry_runs_again(app):
    # Celery's apply(): a Retry raised eagerly re-applies the task (retries + 1).
    app.conf.task_always_eager = True
    runs = []

    @app.task(bind=True, name="t.eager_retry", max_retries=3)
    def flaky(self, x):
        runs.append((self.request.id, self.request.retries, x))
        if self.request.retries < 2:
            raise self.retry(args=(x + 1,), countdown=1)
        return x

    r = flaky.delay(1)
    assert (r.state, r.get()) == ("SUCCESS", 3)
    assert [(n, x) for _, n, x in runs] == [(0, 1), (1, 2), (2, 3)]
    assert len({tid for tid, _, _ in runs}) == 1 and runs[0][0] == r.id
