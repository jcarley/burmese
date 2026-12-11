"""Run one task the way Celery's tracer does, minus broker and backend.

Rust owns consuming, acking and storing results. This module only runs the
task function inside Celery's request context, calls the ``Task`` hooks, and
reports the outcome as a plain dict.

``execute`` is called from many threads at once. Celery's request stack and
``_task_stack`` are thread-local, so concurrent jobs never see each other's
requests. Keep all per-job state in locals.
"""

from __future__ import annotations

import logging
from typing import Any

from burmese import _native, states
from burmese._compat import Compat, for_app
from burmese._wire import exception_to_wire

logger = logging.getLogger(__name__)


def execute(app: Any, job: dict) -> dict:
    """Run ``job`` (see the Rust job shape) and return its outcome dict."""
    _close_old_connections()
    try:
        return _execute(app, job)
    finally:
        _close_old_connections()


def _execute(app: Any, job: dict) -> dict:
    c = for_app(app)
    task_id = job["id"]
    args = list(job.get("args") or ())
    kwargs = dict(job.get("kwargs") or {})
    try:
        task = app.tasks[job["task"]]
    except c.NotRegistered as exc:
        # Celery stores this without a traceback.
        return _outcome(task_id, states.FAILURE, exc=exc)

    context = {
        **(job.get("request") or {}),
        "args": args,
        "kwargs": kwargs,
        "is_eager": False,
        "called_directly": False,
    }
    task_pushed = request_pushed = False
    try:
        c.push_task(task)
        task_pushed = True
        task.push_request(**context)
        request_pushed = True
        return _trace(c, task, task_id, args, kwargs)
    finally:
        if request_pushed:
            task.pop_request()
        if task_pushed:
            c.pop_task()


def _trace(c: Compat, task: Any, task_id: str, args: list, kwargs: dict) -> dict:
    # Like Celery: a task class with a custom __call__ is called, else run().
    fun = task if c.task_has_custom(task, "__call__") else task.run
    einfo = None
    try:
        # before_start is inside the try, as in Celery: if it raises, the task fails.
        task.before_start(task_id, args, kwargs)
        retval = fun(*args, **kwargs)
    except c.Ignore as e:
        # As Celery's tracer: no state stored, no on_failure (the worker acks).
        logger.info("Task %s[%s] ignored", task.name, task_id)
        outcome = _outcome(task_id, states.IGNORED)
        after = e
    except c.Reject as e:
        logger.info("Task %s[%s] rejected (requeue=%s)", task.name, task_id, e.requeue)
        einfo = c.einfo()
        outcome = _outcome(task_id, states.REJECTED, exc=e, einfo=einfo)
        outcome["requeue"] = bool(e.requeue)
        after = e
    except c.Retry as r:
        einfo = c.einfo()
        exc = r.exc if r.exc is not None else r
        outcome = _outcome(task_id, states.RETRY, exc=exc, einfo=einfo)
        _hook(c, task, "on_retry", r.exc, task_id, args, kwargs, einfo)
        after = r
    except Exception as e:
        einfo = c.einfo()
        outcome = _outcome(task_id, states.FAILURE, exc=e, einfo=einfo)
        _hook(c, task, "on_failure", e, task_id, args, kwargs, einfo)
        after = e
    else:
        try:
            _native.dumps(retval)
        except _native.EncodeError as err:
            # What kombu raises when Celery's backend can't encode the result.
            try:
                raise c.EncodeError(TypeError(str(err))) from None
            except c.EncodeError as e:
                einfo = c.einfo()
                outcome = _outcome(task_id, states.FAILURE, exc=e, einfo=einfo)
                _hook(c, task, "on_failure", e, task_id, args, kwargs, einfo)
                after = e
        else:
            outcome = _outcome(task_id, states.SUCCESS, result=retval)
            _hook(c, task, "on_success", retval, task_id, args, kwargs)
            after = retval
    _hook(c, task, "after_return", outcome["state"], after, task_id, args, kwargs, einfo)
    return outcome


def _hook(c: Compat, task: Any, name: str, *args: Any) -> None:
    """Call a Task hook; a hook that raises is logged and changes nothing.

    ``Reject`` and ``MemoryError`` propagate, as in Celery's tracer.
    """
    try:
        getattr(task, name)(*args)
    except (c.Reject, MemoryError):
        raise
    except Exception:
        logger.exception("Task %s[%s] %s handler raised", task.name, task.request.id, name)


def _outcome(
    task_id: str,
    state: str,
    result: Any = None,
    exc: BaseException | None = None,
    einfo: Any = None,
) -> dict:
    return {
        "id": task_id,
        "state": state,
        "result": result,
        "exception": _exception(exc) if exc is not None else None,
        "traceback": einfo.traceback if einfo is not None else None,
    }


def _exception(exc: BaseException) -> dict:
    """Celery's JSON exception triple (``Backend.prepare_exception``)."""
    return exception_to_wire(exc)


def _close_old_connections() -> None:
    """What Celery's Django fixup does on task_prerun/task_postrun."""
    try:
        from django.conf import settings

        if not settings.configured:
            return
        from django.db import close_old_connections
    except ImportError:
        return
    try:
        close_old_connections()
    except Exception:
        logger.exception("close_old_connections() failed")
