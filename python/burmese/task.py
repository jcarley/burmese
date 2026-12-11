"""``burmese.Task``: Celery's task class, publishing through Rust."""

from __future__ import annotations

import threading
import traceback as _traceback
import uuid
from typing import Any

from burmese import _state, states
from burmese.exceptions import Retry

# Task attributes that default to an app setting when left as None (Celery's Task.from_config).
FROM_CONFIG = (
    ("serializer", "task_serializer"),
    ("rate_limit", "task_default_rate_limit"),
    ("priority", "task_default_priority"),
    ("track_started", "task_track_started"),
    ("acks_late", "task_acks_late"),
    ("acks_on_failure_or_timeout", "task_acks_on_failure_or_timeout"),
    ("reject_on_worker_lost", "task_reject_on_worker_lost"),
    ("ignore_result", "task_ignore_result"),
    ("store_errors_even_if_ignored", "task_store_errors_even_if_ignored"),
    ("time_limit", "task_time_limit"),
    ("soft_time_limit", "task_soft_time_limit"),
)
# Task attributes sent with each message unless the caller gives them (Celery's extract_exec_options).
EXEC_OPTIONS = ("queue", "priority", "expires", "time_limit", "soft_time_limit")


class Context:
    """A task request (``celery.app.task.Context``)."""

    id = None
    args = None
    kwargs = None
    retries = 0
    eta = None
    expires = None
    is_eager = False
    headers = None
    delivery_info = None
    reply_to = None
    correlation_id = None
    root_id = None
    parent_id = None
    origin = None
    hostname = None
    group = None
    group_index = None
    chord = None
    chain = None
    callbacks = None
    errbacks = None
    timelimit = None
    ignore_result = False
    _protected = False
    called_directly = True
    taskset = None
    utc = None

    def __init__(self, *args: Any, **kwargs: Any):
        self.update(*args, **kwargs)

    def update(self, *args: Any, **kwargs: Any) -> None:
        self.__dict__.update(*args, **kwargs)

    def get(self, key: str, default: Any = None) -> Any:
        return getattr(self, key, default)

    def __repr__(self) -> str:
        return f"<Context: {vars(self)!r}>"


class Task:
    """A task. ``@app.task`` makes a subclass of this (or of ``base=``) per function."""

    name: str | None = None
    app: Any = None
    #: Check arguments against the function before publishing (Celery's);
    #: default: ``app.strict_typing``.
    typing: bool | None = None
    _signature: Any = None  # the function's inspect.Signature (function tasks)
    max_retries: int | None = 3
    default_retry_delay = 3 * 60
    autoretry_for: tuple = ()
    retry_kwargs: dict = {}
    retry_backoff: bool | int = False
    retry_backoff_max = 600
    retry_jitter = True
    queue = None
    expires = None
    # From the app's config when None (FROM_CONFIG):
    serializer = None
    rate_limit = None
    priority = None
    track_started = None
    acks_late = None
    acks_on_failure_or_timeout = None
    reject_on_worker_lost = None
    ignore_result = None
    store_errors_even_if_ignored = None
    time_limit = None
    soft_time_limit = None

    def __init__(self) -> None:
        self._requests = threading.local()

    # -- binding -------------------------------------------------------
    def bind(self, app: Any) -> None:
        """Fill config-derived attributes and ``task_annotations`` from ``app``."""
        self.app = app
        conf = app.conf
        if self.typing is None:
            self.typing = app.strict_typing
        for attr, key in FROM_CONFIG:
            if getattr(self, attr) is None:
                setattr(self, attr, conf.get(key))
        for annotation in _annotations(conf.task_annotations):
            if callable(annotation) and not isinstance(annotation, dict):
                found = annotation(self)
            else:
                found = annotation.get(self.name) or annotation.get("*")
            for attr, value in (found or {}).items():
                setattr(self, attr, value)

    def _get_app(self) -> Any:
        app = self.app or _state.get_current_app()
        app.finalize()
        return app

    # -- request stack -------------------------------------------------
    @property
    def request_stack(self) -> list[Context]:
        stack = getattr(self._requests, "stack", None)
        if stack is None:
            stack = self._requests.stack = []
        return stack

    def push_request(self, *args: Any, **kwargs: Any) -> None:
        self.request_stack.append(Context(*args, **kwargs))

    def pop_request(self) -> None:
        self.request_stack.pop()

    @property
    def request(self) -> Context:
        stack = self.request_stack
        return stack[-1] if stack else Context()

    # -- running -------------------------------------------------------
    def run(self, *args: Any, **kwargs: Any) -> Any:
        raise NotImplementedError("Tasks must define the run method.")

    def __call__(self, *args: Any, **kwargs: Any) -> Any:
        # Celery's worker stack protection: the worker already pushed this job's
        # request, so a base class whose __call__ calls super() runs in it
        # instead of under a second, empty request.
        stack = self.request_stack
        top = stack[-1] if stack else None
        if top is not None and len(stack) == 1 and not top.called_directly and not top._protected:
            top._protected = True
            return self.run(*args, **kwargs)
        _state.push_task(self)
        self.push_request(args=args, kwargs=kwargs)
        try:
            return self.run(*args, **kwargs)
        finally:
            self.pop_request()
            _state.pop_task()

    def before_start(self, task_id, args, kwargs):
        """Handler called before the task starts."""

    def on_success(self, retval, task_id, args, kwargs):
        """Success handler."""

    def on_retry(self, exc, task_id, args, kwargs, einfo):
        """Retry handler."""

    def on_failure(self, exc, task_id, args, kwargs, einfo):
        """Error handler."""

    def after_return(self, status, retval, task_id, args, kwargs, einfo):
        """Handler called after the task returns."""

    # -- calling -------------------------------------------------------
    def delay(self, *args: Any, **kwargs: Any) -> Any:
        return self.apply_async(args, kwargs)

    def apply_async(self, args=None, kwargs=None, task_id=None, **options: Any) -> Any:
        app = self._get_app()
        if self.typing and self._signature is not None:
            self._signature.bind(*(args or ()), **(kwargs or {}))  # TypeError, as Celery
        preopts = {k: getattr(self, k) for k in EXEC_OPTIONS if getattr(self, k, None) is not None}
        options = {**preopts, **options}
        options.setdefault("ignore_result", self.ignore_result)
        if app.conf.task_always_eager:
            from burmese import _native

            # As Celery: arguments go through the serializer even when eager.
            try:
                args, kwargs = _native.loads(_native.dumps([list(args or ()), dict(kwargs or {})]))
            except _native.EncodeError as exc:
                from burmese.exceptions import EncodeError

                raise EncodeError(exc) from exc
            with _denied_join_result():
                return self.apply(args, kwargs, task_id=task_id or str(uuid.uuid4()), **options)
        return app.send_task(self.name, args, kwargs, task_id=task_id, task_type=self, **options)

    def apply(self, args=None, kwargs=None, task_id=None, throw=None, **options: Any) -> Any:
        """Run the task here and now; an ``EagerResult``."""
        from burmese.result import EagerResult

        app = self._get_app()
        args, kwargs = list(args or ()), dict(kwargs or {})
        task_id = task_id or str(uuid.uuid4())
        if throw is None:
            throw = app.conf.task_eager_propagates
        parent = _state.get_current_worker_task()
        request = {
            "id": task_id,
            "args": args,
            "kwargs": kwargs,
            "retries": options.get("retries", 0),
            "is_eager": True,
            "called_directly": False,
            "root_id": (parent.request.root_id or parent.request.id) if parent else task_id,
            "parent_id": parent.request.id if parent else None,
            "delivery_info": {"is_eager": True, "routing_key": options.get("queue"),
                              "priority": options.get("priority")},
            "timelimit": [options.get("time_limit"), options.get("soft_time_limit")],
            "expires": options.get("expires"),
            "ignore_result": options.get("ignore_result", False),
        }
        fun = self if task_has_custom(self, "__call__") else self.run
        tb = None
        _state.push_task(self)
        self.push_request(**request)
        try:
            try:
                self.before_start(task_id, args, kwargs)
                retval = fun(*args, **kwargs)
            except Retry as exc:
                state, retval, tb = states.RETRY, exc, _traceback.format_exc()
                self.on_retry(exc.exc, task_id, args, kwargs, None)
            except Exception as exc:
                state, retval, tb = states.FAILURE, exc, _traceback.format_exc()
                self.on_failure(exc, task_id, args, kwargs, None)
                if throw:
                    raise
            else:
                state = states.SUCCESS
                self.on_success(retval, task_id, args, kwargs)
            self.after_return(state, retval, task_id, args, kwargs, None)
        finally:
            self.pop_request()
            _state.pop_task()
        eager_call = getattr(retval, "eager_call", None) if state == states.RETRY else None
        if eager_call is not None:
            retry_args, retry_kwargs, retry_options = eager_call
            return self.apply(
                retry_args, retry_kwargs, task_id=task_id, throw=throw,
                **{**options, **retry_options, "retries": request["retries"] + 1},
            )
        return EagerResult(task_id, retval, state, traceback=tb, app=app)

    def update_state(self, task_id=None, state=None, meta=None, **kwargs: Any) -> None:
        """Store a state for ``task_id`` (default: this request's), as Celery's
        ``backend.store_result``: e.g. ``state="PROGRESS", meta={"done": 3}``."""
        from burmese._wire import exception_to_wire
        from burmese.result import E_NO_BACKEND

        app = self._get_app()
        if not app.conf.result_backend:
            raise NotImplementedError(E_NO_BACKEND)
        ready = state in states.READY_STATES
        app.client.store({
            "task_id": task_id or self.request.id,
            "status": state,
            "result": exception_to_wire(meta) if isinstance(meta, BaseException) else meta,
            "traceback": None,
            "children": [],
            "date_done": app.now().isoformat() if ready else None,
        })

    def retry(self, args=None, kwargs=None, exc=None, throw=True, eta=None, countdown=None,
              max_retries=None, **options: Any) -> Any:
        """Republish this task (same id, ``retries + 1``) and raise ``Retry``
        (Celery 5.7's ``Task.retry``). Past ``max_retries`` it raises ``exc``,
        else ``MaxRetriesExceededError``."""
        from burmese.exceptions import MaxRetriesExceededError, Reject

        request = self.request
        retries = request.retries + 1
        if max_retries is not None:
            self.override_max_retries = max_retries
        max_retries = self.max_retries if max_retries is None else max_retries
        if request.called_directly:
            raise exc or Retry("Task can be retried", None)
        if not eta and countdown is None:
            countdown = self.default_retry_delay
        args = request.args if args is None else args
        kwargs = request.kwargs if kwargs is None else kwargs
        if max_retries is not None and retries > max_retries:
            if exc:
                raise exc
            raise MaxRetriesExceededError(
                f"Can't retry {self.name}[{request.id}] args:{args} kwargs:{kwargs}",
                task_args=args, task_kwargs=kwargs,
            )
        ret = Retry(exc=exc, when=eta or countdown, is_eager=request.is_eager)
        if request.is_eager:
            # What apply() re-runs with (Celery's Retry.sig, without canvas).
            ret.eager_call = (args, kwargs, options)
            if throw:
                raise ret
            return ret
        delivery_info = request.delivery_info or {}
        hard, soft = request.timelimit or (None, None)
        send = {
            "queue": delivery_info.get("routing_key") if delivery_info.get("exchange") == "" else None,
            "priority": delivery_info.get("priority"),
            "expires": request.expires,
            "time_limit": hard,
            "soft_time_limit": soft,
            "root_id": request.root_id,
            "parent_id": request.parent_id,
            "shadow": getattr(request, "shadow", None),
            "origin": request.origin,
            "properties_origin": request.origin,
            "reply_to": request.reply_to,
            "ignore_result": request.ignore_result or self.ignore_result,
            **options,
        }
        try:
            self._get_app().send_task(
                self.name, args, kwargs, task_id=request.id, countdown=countdown, eta=eta,
                retries=retries, task_type=self, **send,
            )
        except Exception as e:
            raise Reject(e, requeue=False) from e
        if throw:
            raise ret
        return ret

    def AsyncResult(self, task_id: str, **kwargs: Any) -> Any:  # noqa: N802 - Celery's name
        from burmese.result import AsyncResult

        return AsyncResult(task_id, app=self._get_app(), **kwargs)

    def __repr__(self) -> str:
        return f"<@task: {self.name} of {self.app.main if self.app else '?'}>"


def task_has_custom(task: Any, attr: str) -> bool:
    """Whether ``task``'s class overrides ``attr`` (Celery's ``task_has_custom``)."""
    for cls in type(task).__mro__:
        if cls is Task:
            return False
        if attr in vars(cls):
            return True
    return False


def _annotations(value: Any) -> list[Any]:
    if not value:
        return []
    return list(value) if isinstance(value, (list, tuple)) else [value]


class _denied_join_result:
    """``result.get()`` raises inside (Celery's ``denied_join_result``)."""

    def __enter__(self) -> None:
        self._was = _state.task_join_will_block()
        _state._set_task_join_will_block(True)

    def __exit__(self, *exc: Any) -> None:
        _state._set_task_join_will_block(self._was)
