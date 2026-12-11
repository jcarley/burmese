"""What the worker's Python side needs from an app, for either kind.

A ``burmese.Celery`` app gets Burmese's own pieces (no Celery import); a
``celery.Celery`` app gets Celery's, imported only then. Everything else in
the runner, limits and CLI is shared.
"""

from __future__ import annotations

import sys
import traceback
import weakref
from dataclasses import dataclass
from typing import Any, Callable

_cache: weakref.WeakKeyDictionary = weakref.WeakKeyDictionary()


@dataclass(frozen=True)
class Compat:
    Ignore: type
    Reject: type
    Retry: type
    NotRegistered: type
    EncodeError: type
    SoftTimeLimitExceeded: type
    push_task: Callable[[Any], None]
    pop_task: Callable[[], None]
    task_has_custom: Callable[[Any, str], bool]
    set_join_will_block: Callable[[bool], None]
    install_stack_protection: Callable[[], None]
    task_formatter: type
    einfo: Callable[[], Any]  # the hooks' ``einfo`` for the exception being handled
    queues: Callable[[Any], list[str]]
    signals_hooked: Callable[[Any], list[str]]


def is_burmese_app(app: Any) -> bool:
    from burmese.app import Celery

    return isinstance(app, Celery)


def is_celery_app(app: Any) -> bool:
    celery = sys.modules.get("celery")
    return celery is not None and isinstance(app, celery.Celery)


def for_app(app: Any) -> Compat:
    found = _cache.get(app)
    if found is None:
        found = _cache[app] = _burmese() if is_burmese_app(app) else _celery()
    return found


class ExceptionInfo:
    """The ``einfo`` passed to task hooks (billiard's ``ExceptionInfo``, its common parts)."""

    def __init__(self) -> None:
        self.type, self.exception, self.tb = sys.exc_info()
        self.traceback = traceback.format_exc()

    def __str__(self) -> str:
        return self.traceback


def _burmese() -> Compat:
    from burmese import _state, exceptions
    from burmese._config import queue_names
    from burmese.task import task_has_custom
    from burmese.utils.log import TaskFormatter

    return Compat(
        Ignore=exceptions.Ignore,
        Reject=exceptions.Reject,
        Retry=exceptions.Retry,
        NotRegistered=exceptions.NotRegistered,
        EncodeError=exceptions.EncodeError,
        SoftTimeLimitExceeded=exceptions.SoftTimeLimitExceeded,
        push_task=_state.push_task,
        pop_task=_state.pop_task,
        task_has_custom=task_has_custom,
        set_join_will_block=_state._set_task_join_will_block,
        install_stack_protection=lambda: None,
        task_formatter=TaskFormatter,
        einfo=ExceptionInfo,
        queues=lambda app: queue_names(app.conf.task_queues),
        signals_hooked=lambda app: [],
    )


def _celery() -> Compat:
    from billiard.einfo import ExceptionInfo as CeleryExceptionInfo
    from celery._state import _set_task_join_will_block, _task_stack
    from celery.app.log import TaskFormatter
    from celery.app.trace import _install_stack_protection, task_has_custom
    from celery.exceptions import Ignore, NotRegistered, Reject, Retry, SoftTimeLimitExceeded
    from kombu.exceptions import EncodeError

    from burmese.cli import celery_signals_hooked

    return Compat(
        Ignore=Ignore,
        Reject=Reject,
        Retry=Retry,
        NotRegistered=NotRegistered,
        EncodeError=EncodeError,
        SoftTimeLimitExceeded=SoftTimeLimitExceeded,
        push_task=_task_stack.push,
        pop_task=_task_stack.pop,
        task_has_custom=task_has_custom,
        set_join_will_block=_set_task_join_will_block,
        install_stack_protection=_install_stack_protection,
        task_formatter=TaskFormatter,
        einfo=CeleryExceptionInfo,
        queues=lambda app: list(app.amqp.queues),
        signals_hooked=celery_signals_hooked,
    )
