"""Celery's exceptions, under the same names (``celery.exceptions``).

Burmese reports them in results under Celery's module names (see
``burmese._wire``), so Celery clients rebuild them as their own classes.
"""

from __future__ import annotations

import numbers
import reprlib

__all__ = [
    "CeleryError", "TaskPredicate", "Retry", "Ignore", "Reject", "ImproperlyConfigured",
    "SecurityError", "TaskError", "QueueNotFound", "NotRegistered", "TimeoutError",
    "MaxRetriesExceededError", "TaskRevokedError", "InvalidTaskError",
    "SoftTimeLimitExceeded", "TimeLimitExceeded", "WorkerLostError", "Terminated",
    "EncodeError", "DecodeError",
]  # fmt: skip

UNREGISTERED_FMT = "Task of kind {0} never registered, please make sure it's imported."


class CeleryError(Exception):
    """Base class for all Celery errors."""


class TaskPredicate(CeleryError):
    """Base class for task-related semi-predicates."""


class Retry(TaskPredicate):
    """The task is to be retried later."""

    message = None
    exc = None
    when = None

    def __init__(self, message=None, exc=None, when=None, is_eager=False, sig=None, **kwargs):
        self.message = message
        if isinstance(exc, str):
            self.exc, self.excs = None, exc
        else:
            self.exc, self.excs = exc, (reprlib.repr(exc) if exc else None)
        self.when = when
        self.is_eager = is_eager
        self.sig = sig
        super().__init__(self, exc, when, **kwargs)

    def humanize(self):
        if isinstance(self.when, numbers.Number):
            return f"in {self.when}s"
        return f"at {self.when}"

    def __str__(self):
        if self.message:
            return self.message
        if self.excs:
            return f"Retry {self.humanize()}: {self.excs}"
        return f"Retry {self.humanize()}"

    def __reduce__(self):
        return self.__class__, (self.message, self.exc, self.when)


class Ignore(TaskPredicate):
    """A task can raise this to ignore doing state updates."""


class Reject(TaskPredicate):
    """A task can raise this if it wants to reject/re-queue the message."""

    def __init__(self, reason=None, requeue=False):
        self.reason = reason
        self.requeue = requeue
        super().__init__(reason, requeue)

    def __repr__(self):
        return f"reject requeue={self.requeue}: {self.reason}"


class ImproperlyConfigured(CeleryError):
    """Burmese is somehow improperly configured."""


class SecurityError(CeleryError):
    """Security related exception."""


class TaskError(CeleryError):
    """Task related errors."""


class QueueNotFound(KeyError, TaskError):
    """Task routed to a queue not in ``conf.queues``."""


class NotRegistered(KeyError, TaskError):
    """The task is not registered."""

    def __repr__(self):
        return UNREGISTERED_FMT.format(self)


class TimeoutError(TaskError):  # noqa: A001 - Celery's name
    """The operation timed out."""


class MaxRetriesExceededError(TaskError):
    """The tasks max restart limit has been exceeded."""

    def __init__(self, *args, **kwargs):
        self.task_args = kwargs.pop("task_args", [])
        self.task_kwargs = kwargs.pop("task_kwargs", dict())
        super().__init__(*args, **kwargs)


class TaskRevokedError(TaskError):
    """The task has been revoked, so no result available."""


class InvalidTaskError(TaskError):
    """The task has invalid data or ain't properly constructed."""


# billiard's (Celery re-exports them).
class TimeLimitExceeded(Exception):
    """The time limit has been exceeded and the job has been terminated."""

    def __str__(self):
        return "TimeLimitExceeded%s" % (self.args,)


class SoftTimeLimitExceeded(Exception):
    """The soft time limit has been exceeded."""

    def __str__(self):
        return "SoftTimeLimitExceeded%s" % (self.args,)


class WorkerLostError(Exception):
    """The worker processing a job has exited prematurely."""


class Terminated(Exception):
    """The worker processing a job has been terminated by user request."""


# kombu's.
class EncodeError(Exception):
    """Cannot encode object."""


class DecodeError(Exception):
    """Cannot decode object."""
