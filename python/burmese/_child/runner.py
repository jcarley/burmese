"""Run one Celery task the way Celery's tracer does, minus broker and backend.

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

from billiard.einfo import ExceptionInfo
from celery import states
from celery._state import _task_stack
from celery.app.trace import task_has_custom
from celery.exceptions import Ignore, NotRegistered, Reject, Retry
from kombu.exceptions import EncodeError

from burmese import _native

logger = logging.getLogger(__name__)


def execute(app: Any, job: dict) -> dict:
    """Run ``job`` (see the Rust job shape) and return its outcome dict."""
    _close_old_connections()
    try:
        return _execute(app, job)
    finally:
        _close_old_connections()


def _execute(app: Any, job: dict) -> dict:
    task_id = job["id"]
    args = list(job.get("args") or ())
    kwargs = dict(job.get("kwargs") or {})
    try:
        task = app.tasks[job["task"]]
    except NotRegistered as exc:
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
        _task_stack.push(task)
        task_pushed = True
        task.push_request(**context)
        request_pushed = True
        return _trace(task, task_id, args, kwargs)
    finally:
        if request_pushed:
            task.pop_request()
        if task_pushed:
            _task_stack.pop()


def _trace(task: Any, task_id: str, args: list, kwargs: dict) -> dict:
    # Like Celery: a task class with a custom __call__ is called, else run().
    fun = task if task_has_custom(task, "__call__") else task.run
    einfo = None
    try:
        # before_start is inside the try, as in Celery: if it raises, the task fails.
        task.before_start(task_id, args, kwargs)
        retval = fun(*args, **kwargs)
    except Ignore as e:
        # As Celery's tracer: no state stored, no on_failure (the worker acks).
        logger.info("Task %s[%s] ignored", task.name, task_id)
        outcome = _outcome(task_id, states.IGNORED)
        after = e
    except Reject as e:
        logger.info("Task %s[%s] rejected (requeue=%s)", task.name, task_id, e.requeue)
        einfo = ExceptionInfo()
        outcome = _outcome(task_id, states.REJECTED, exc=e, einfo=einfo)
        outcome["requeue"] = bool(e.requeue)
        after = e
    except Retry as r:
        einfo = ExceptionInfo()
        exc = r.exc if r.exc is not None else r
        outcome = _outcome(task_id, states.RETRY, exc=exc, einfo=einfo)
        _hook(task, "on_retry", r.exc, task_id, args, kwargs, einfo)
        after = r
    except Exception as e:
        einfo = ExceptionInfo()
        outcome = _outcome(task_id, states.FAILURE, exc=e, einfo=einfo)
        _hook(task, "on_failure", e, task_id, args, kwargs, einfo)
        after = e
    else:
        try:
            _native.dumps(retval)
        except _native.EncodeError as err:
            # What kombu raises when Celery's backend can't encode the result.
            try:
                raise EncodeError(TypeError(str(err))) from None
            except EncodeError as e:
                einfo = ExceptionInfo()
                outcome = _outcome(task_id, states.FAILURE, exc=e, einfo=einfo)
                _hook(task, "on_failure", e, task_id, args, kwargs, einfo)
                after = e
        else:
            outcome = _outcome(task_id, states.SUCCESS, result=retval)
            _hook(task, "on_success", retval, task_id, args, kwargs)
            after = retval
    _hook(task, "after_return", outcome["state"], after, task_id, args, kwargs, einfo)
    return outcome


def _hook(task: Any, name: str, *args: Any) -> None:
    """Call a Task hook; a hook that raises is logged and changes nothing.

    ``Reject`` and ``MemoryError`` propagate, as in Celery's tracer.
    """
    try:
        getattr(task, name)(*args)
    except (Reject, MemoryError):
        raise
    except Exception:
        logger.exception("Task %s[%s] %s handler raised", task.name, task.request.id, name)


def _outcome(
    task_id: str,
    state: str,
    result: Any = None,
    exc: BaseException | None = None,
    einfo: ExceptionInfo | None = None,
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
    exc_type = type(exc)
    return {
        "exc_type": getattr(exc_type, "__qualname__", exc_type.__name__),
        "exc_message": [_json_safe(a) for a in exc.args],
        "exc_module": exc_type.__module__,
    }


def _json_safe(value: Any) -> Any:
    try:
        _native.dumps(value)
        return value
    except Exception:
        try:
            return repr(value)
        except Exception:
            return f"<unrepresentable {type(value).__name__}>"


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
