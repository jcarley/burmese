"""Exceptions to and from Celery's JSON result triple.

``{exc_type, exc_message, exc_module}`` is what Celery's backends store
(``Backend.prepare_exception``) and rebuild (``exception_to_python``).
"""

from __future__ import annotations

import sys
from typing import Any

from burmese import exceptions as _exc

# Burmese's copies of Celery's, billiard's and kombu's exceptions, by the module
# Celery reports them under. Rebuilt to Burmese's classes, whatever is installed.
_CELERY_MODULE = {
    **{name: "celery.exceptions" for name in (
        "CeleryError", "TaskPredicate", "Retry", "Ignore", "Reject", "ImproperlyConfigured",
        "SecurityError", "TaskError", "QueueNotFound", "NotRegistered", "TimeoutError",
        "MaxRetriesExceededError", "TaskRevokedError", "InvalidTaskError",
    )},
    **{name: "billiard.exceptions" for name in (
        "SoftTimeLimitExceeded", "TimeLimitExceeded", "WorkerLostError", "Terminated",
    )},
    "EncodeError": "kombu.exceptions",
    "DecodeError": "kombu.exceptions",
}  # fmt: skip
_BY_WIRE = {(module, name): getattr(_exc, name) for name, module in _CELERY_MODULE.items()}


def exception_to_wire(exc: BaseException) -> dict:
    """Celery's JSON triple for ``exc``; Burmese's own under Celery's module."""
    exc_type = type(exc)
    name = getattr(exc_type, "__qualname__", exc_type.__name__)
    module = exc_type.__module__
    if module == _exc.__name__ and name in _CELERY_MODULE:
        module = _CELERY_MODULE[name]
    return {
        "exc_type": name,
        "exc_message": [json_safe(a) for a in exc.args],
        "exc_module": module,
    }


def exception_from_wire(exc: Any) -> BaseException | None:
    """The exception a stored triple describes (Celery's ``exception_to_python``).

    Celery's, billiard's and kombu's names give ``burmese.exceptions`` classes.
    Other modules are only looked up if already imported (never imported here);
    an unknown class is synthesized under its name.
    """
    if not exc:
        return None
    if isinstance(exc, BaseException):
        return exc
    exc = dict(exc)
    exc_module = exc.get("exc_module")
    try:
        exc_type = exc["exc_type"]
    except KeyError as e:
        raise ValueError("Exception information must include the exception type") from e
    cls = _BY_WIRE.get((exc_module, exc_type))
    if cls is None and exc_module is not None:
        try:
            cls = sys.modules[exc_module]
            for name in exc_type.split("."):
                cls = getattr(cls, name)
        except (KeyError, AttributeError):
            cls = None
    if cls is None:
        cls = type(exc_type, (Exception,), {"__module__": _exc.__name__})
    exc_msg = exc.get("exc_message", "")
    if not isinstance(cls, type) or not issubclass(cls, BaseException):
        fake = exc_type if exc_module is None else f"{exc_module}.{exc_type}"
        raise _exc.SecurityError(f"Expected an exception class, got {fake} with payload {exc_msg}")
    try:
        return cls(*exc_msg) if isinstance(exc_msg, (tuple, list)) else cls(exc_msg)
    except Exception:
        return Exception(f"{cls}({exc_msg})")


def json_safe(value: Any) -> Any:
    """``value`` if it encodes as JSON, else its repr (Celery's ``ensure_serializable``)."""
    from burmese import _native

    try:
        _native.dumps(value)
        return value
    except Exception:
        try:
            return repr(value)
        except Exception:
            return f"<unrepresentable {type(value).__name__}>"
