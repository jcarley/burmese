"""``burmese.result.AsyncResult``: Celery's result API, waiting through Rust."""

import json
import threading

import pytest

from conftest import REDIS_URL


@pytest.fixture
def app(redis_client):
    from burmese import Celery, _state

    app = Celery("r", broker=REDIS_URL, backend=REDIS_URL, set_as_current=False)
    yield app
    _state._set_task_join_will_block(False)


def _store(redis_client, task_id, status, result, traceback=None):
    meta = {"status": status, "result": result, "traceback": traceback, "children": [],
            "date_done": None, "task_id": task_id}
    redis_client.set(f"celery-task-meta-{task_id}", json.dumps(meta))
    redis_client.publish(f"celery-task-meta-{task_id}", json.dumps(meta))


def _boom(msg="kaboom"):
    return {"exc_type": "ValueError", "exc_message": [msg], "exc_module": "builtins"}


def test_get_success(app, redis_client):
    threading.Timer(0.2, _store, (redis_client, "s", "SUCCESS", 5)).start()
    r = app.AsyncResult("s")
    assert r.get(timeout=5) == 5
    assert r.ready() and r.successful() and not r.failed() and r.state == r.status == "SUCCESS"


def test_get_failure_raises_original_type(app, redis_client):
    _store(redis_client, "f", "FAILURE", _boom(), "Traceback ...")
    r = app.AsyncResult("f")
    with pytest.raises(ValueError, match="kaboom"):
        r.get(timeout=5)
    assert r.failed() and r.traceback == "Traceback ..."
    assert isinstance(r.result, ValueError) and r.info is r.result


def test_get_propagate_false_returns_exc(app, redis_client):
    _store(redis_client, "p", "FAILURE", _boom())
    assert isinstance(app.AsyncResult("p").get(timeout=5, propagate=False), ValueError)


def test_get_timeout_raises_timeouterror(app):
    from burmese.exceptions import TimeoutError

    with pytest.raises(TimeoutError, match="The operation timed out"):
        app.AsyncResult("never").get(timeout=0.3)


def test_pending_state_and_ready(app):
    r = app.AsyncResult("unknown")
    assert r.state == "PENDING" and not r.ready() and r.result is None


def test_retry_state_is_not_ready(app, redis_client):
    _store(redis_client, "rt", "RETRY", _boom("again"))
    r = app.AsyncResult("rt")
    assert r.state == "RETRY" and not r.ready() and isinstance(r.result, ValueError)


def test_get_inside_task_raises(app):
    from burmese import _state

    _state._set_task_join_will_block(True)
    with pytest.raises(RuntimeError, match=r"Never call result.get\(\) within a task"):
        app.AsyncResult("x").get(timeout=1)
    # Celery's escape hatch.
    with pytest.raises(Exception, match="timed out"):
        app.AsyncResult("x").get(timeout=0.2, disable_sync_subtasks=False)


def test_revoked_raises(app, redis_client):
    from burmese.exceptions import TaskRevokedError

    rev = {"exc_type": "TaskRevokedError", "exc_message": ["expired"], "exc_module": "celery.exceptions"}
    _store(redis_client, "rv", "REVOKED", rev)
    with pytest.raises(TaskRevokedError):
        app.AsyncResult("rv").get(timeout=5)


def test_no_backend(redis_client):
    from burmese import Celery

    app = Celery("nb", broker=REDIS_URL, set_as_current=False)
    with pytest.raises(NotImplementedError, match="No result backend is configured"):
        app.AsyncResult("x").get(timeout=1)


def test_custom_state_from_a_celery_worker(app, redis_client):
    # A Celery task's update_state(state="PROGRESS", meta=...) stored mid-run.
    from burmese.exceptions import TimeoutError

    _store(redis_client, "p1", "PROGRESS", {"done": 3})
    r = app.AsyncResult("p1")
    assert (r.state, r.info, r.ready()) == ("PROGRESS", {"done": 3}, False)
    with pytest.raises(TimeoutError):
        r.get(timeout=0.3)


def test_update_state_stores_custom_state(app, redis_client):
    @app.task(bind=True, name="t.progress")
    def progress(self):
        self.update_state(state="PROGRESS", meta={"done": 1})
        self.update_state(task_id="other", state="PROGRESS", meta={"done": 2})

    progress.push_request(id="p2", called_directly=False)
    try:
        progress.run()
    finally:
        progress.pop_request()
    for tid, done in (("p2", 1), ("other", 2)):
        stored = json.loads(redis_client.get(f"celery-task-meta-{tid}"))
        assert (stored["status"], stored["result"]) == ("PROGRESS", {"done": done})
    assert app.AsyncResult("p2").state == "PROGRESS"
