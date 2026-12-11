"""``burmese.exceptions``, ``burmese.states``, task logging and the wire mapping."""

import logging
import sys
import types

import pytest


def test_wire_names_are_celerys():
    from burmese._wire import exception_to_wire
    from burmese.exceptions import EncodeError, NotRegistered, Retry, WorkerLostError

    assert exception_to_wire(WorkerLostError("x")) == {
        "exc_type": "WorkerLostError", "exc_message": ["x"], "exc_module": "billiard.exceptions",
    }
    assert exception_to_wire(NotRegistered("t"))["exc_module"] == "celery.exceptions"
    assert exception_to_wire(EncodeError("e"))["exc_module"] == "kombu.exceptions"
    assert exception_to_wire(ValueError("v"))["exc_module"] == "builtins"
    # A Retry's own args hold itself (Celery's); only the JSON-safe parts are kept.
    assert exception_to_wire(Retry(when=1))["exc_type"] == "Retry"


def test_rebuild_builtin():
    from burmese._wire import exception_from_wire

    exc = exception_from_wire({"exc_type": "ValueError", "exc_message": ["kaboom"], "exc_module": "builtins"})
    assert type(exc) is ValueError and exc.args == ("kaboom",)


def test_rebuild_celery_names_without_celery():
    from burmese import exceptions as bx
    from burmese._wire import exception_from_wire

    for module, name, cls in [
        ("celery.exceptions", "NotRegistered", bx.NotRegistered),
        ("celery.exceptions", "Retry", bx.Retry),
        ("billiard.exceptions", "WorkerLostError", bx.WorkerLostError),
        ("billiard.exceptions", "TimeLimitExceeded", bx.TimeLimitExceeded),
        ("kombu.exceptions", "EncodeError", bx.EncodeError),
    ]:
        exc = exception_from_wire({"exc_type": name, "exc_message": ["m"], "exc_module": module})
        assert type(exc) is cls, (module, name)


def test_rebuild_unknown_module_synthesizes():
    from burmese._wire import exception_from_wire

    exc = exception_from_wire({"exc_type": "Boom", "exc_message": ["b"], "exc_module": "nope.mod"})
    assert type(exc).__name__ == "Boom" and isinstance(exc, Exception)
    assert exc.args == ("b",)


def test_rebuild_unloaded_module_is_not_imported():
    # As Celery: only modules already in sys.modules are looked in (never imported).
    from burmese._wire import exception_from_wire

    assert "json.tool" not in sys.modules
    exc = exception_from_wire({"exc_type": "X", "exc_message": [], "exc_module": "json.tool"})
    assert "json.tool" not in sys.modules
    assert type(exc).__name__ == "X"


def test_rebuild_non_exception_is_refused():
    from burmese._wire import exception_from_wire
    from burmese.exceptions import SecurityError

    with pytest.raises(SecurityError):
        exception_from_wire({"exc_type": "system", "exc_message": ["ls"], "exc_module": "os"})


def test_rebuild_exception_with_strict_init():
    from burmese._wire import exception_from_wire

    mod = types.ModuleType("strict_mod")

    class Strict(Exception):
        def __init__(self, a, b):
            super().__init__(a, b)

    mod.Strict = Strict
    sys.modules["strict_mod"] = mod
    try:
        exc = exception_from_wire({"exc_type": "Strict", "exc_message": ["only"], "exc_module": "strict_mod"})
    finally:
        del sys.modules["strict_mod"]
    assert type(exc) is Exception and "only" in str(exc)  # Celery's fallback


def test_exception_str_like_celery():
    from burmese.exceptions import MaxRetriesExceededError, Reject, Retry, TimeLimitExceeded

    assert str(Retry(exc=ValueError("x"), when=5)) == "Retry in 5s: ValueError('x')"
    assert str(TimeLimitExceeded(2.0)) == "TimeLimitExceeded(2.0,)"
    assert Reject("why", requeue=True).requeue is True
    assert MaxRetriesExceededError("m", task_args=[1]).task_args == [1]


def test_states():
    from burmese import states

    assert states.SUCCESS == "SUCCESS" and states.SUCCESS in states.READY_STATES
    assert states.RETRY in states.UNREADY_STATES and states.FAILURE in states.PROPAGATE_STATES


def test_task_logger_parent():
    from burmese.utils.log import get_task_logger

    assert get_task_logger("x.y").parent.name == "celery.task"
    with pytest.raises(RuntimeError):
        get_task_logger("celery.task")


def test_task_formatter_without_task():
    from burmese.utils.log import TaskFormatter

    rec = logging.LogRecord("x", logging.INFO, "f", 1, "hi", (), None)
    assert TaskFormatter("%(task_name)s[%(task_id)s] %(message)s").format(rec) == "???[???] hi"
