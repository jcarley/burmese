"""``burmese.Celery``: the app, as Celery's (``celery.app.base.Celery``)."""

from __future__ import annotations

import functools
import importlib
import inspect
import os
import random
import socket
import threading
import uuid
from datetime import datetime, timedelta, timezone, tzinfo
from typing import Any

from burmese import _native, _state
from burmese.exceptions import EncodeError
from burmese._config import Settings
from burmese._routes import route
from burmese.task import Task

_shared_tasks: list[tuple[Any, dict[str, Any]]] = []
_thread_oid = threading.local()
ARGSREPR_MAXSIZE = 1024


def gen_task_name(app: Any, name: str, module: str) -> str:
    if module == "__main__" and app.main:
        module = app.main
    return f"{module}.{name}"


def shared_task(*args: Any, **opts: Any) -> Any:
    """Register a task with every app, current and future (Celery's ``shared_task``).

    Returns a proxy: calling it, or reading its attributes, uses the current
    app's task of that name.
    """

    def create(fun: Any) -> Any:
        name = opts.get("name") or f"{fun.__module__}.{fun.__name__}"
        _shared_tasks.append((fun, opts))
        for app in _state.all_apps():
            if app.finalized:
                app._task_from_fun(fun, **opts)
        return _SharedTask(name)

    if len(args) == 1 and callable(args[0]) and not opts:
        return create(args[0])
    return create


class _SharedTask:
    def __init__(self, name: str):
        object.__setattr__(self, "name", name)

    def _task(self) -> Task:
        return _state.get_current_app().tasks[self.name]

    def __getattr__(self, attr: str) -> Any:
        return getattr(self._task(), attr)

    def __call__(self, *args: Any, **kwargs: Any) -> Any:
        return self._task()(*args, **kwargs)

    def __repr__(self) -> str:
        return f"<@task: {self.name} (shared)>"


class TaskRegistry(dict):
    """The task registry: a missing name raises ``NotRegistered``, as Celery's."""

    def __missing__(self, key: str) -> Task:
        from burmese.exceptions import NotRegistered

        raise NotRegistered(key)


class _Loader:
    def __init__(self, app: Celery):
        self.app = app

    def import_default_modules(self) -> None:
        self.app.finalize()


class Celery:
    """An app: its config, its tasks and the client that publishes them."""

    Task = Task

    def __init__(
        self,
        main: str | None = None,
        broker: str | None = None,
        backend: str | None = None,
        include: Any = None,
        set_as_current: bool = True,
        strict_typing: bool = True,
        **kwargs: Any,
    ):
        self.main = main
        self.strict_typing = strict_typing
        preconf = {k: v for k, v in kwargs.items() if not k.startswith("_")}
        if broker:
            preconf["broker_url"] = broker
        if backend:
            preconf["result_backend"] = backend
        if include:
            preconf["include"] = tuple(include)
        self.conf = Settings(preconf)
        self.finalized = False
        self.loader = _Loader(self)
        self._tasks: TaskRegistry = TaskRegistry()
        self._unbound: list[Task] = []
        self._autodiscover: list[tuple[Any, str]] = []
        self._finalize_lock = threading.RLock()
        _state._register_app(self)
        if set_as_current:
            self.set_current()

    def __repr__(self) -> str:
        return f"<Celery {self.main or '__main__'} at {id(self):#x}>"

    def set_current(self) -> None:
        _state.set_current_app(self)

    def config_from_object(self, obj: Any, silent: bool = False, force: bool = False, namespace: str | None = None) -> None:
        self.conf.config_from_object(obj, namespace=namespace, force=force)

    # -- tasks ---------------------------------------------------------
    @property
    def tasks(self) -> dict[str, Task]:
        self.finalize()
        return self._tasks

    def task(self, *args: Any, **opts: Any) -> Any:
        if len(args) == 1 and callable(args[0]) and not opts:
            return self._task_from_fun(args[0])

        def inner(fun: Any) -> Task:
            return self._task_from_fun(fun, **opts)

        return inner

    def _task_from_fun(self, fun: Any, name: str | None = None, base: Any = None, bind: bool = False, **options: Any) -> Task:
        name = name or gen_task_name(self, fun.__name__, fun.__module__)
        if name in self._tasks:
            return self._tasks[name]
        base = base or self.Task
        attrs = {
            "app": self,
            "name": name,
            "run": fun if bind else staticmethod(fun),
            "_decorated": True,
            "__doc__": fun.__doc__,
            "__module__": fun.__module__,
            "__qualname__": fun.__qualname__,
            "__wrapped__": fun,
            "_signature": _signature(fun, bind),
            **options,
        }
        task = type(fun.__name__, (base,), attrs)()
        self._tasks[name] = task
        if self.finalized:
            task.bind(self)
        else:
            self._unbound.append(task)
        _setup_autoretry(task)
        return task

    def autodiscover_tasks(self, packages: Any = None, related_name: str = "tasks", force: bool = False) -> None:
        """Import ``<package>.<related_name>`` for each package when the app is
        finalized; with no packages and Django configured, every installed app."""
        self._autodiscover.append((packages, related_name))
        if force or self.finalized:
            self._discover()

    def _discover(self) -> None:
        while self._autodiscover:
            packages, related_name = self._autodiscover.pop(0)
            if packages is None:
                packages = _django_app_names()
            elif callable(packages):
                packages = packages()
            for package in packages:
                _import_related(package, related_name)

    def finalize(self, auto: bool = False) -> None:
        if self.finalized:
            return
        with self._finalize_lock:
            if self.finalized:
                return
            self.finalized = True
            _django_setup()
            for fun, opts in list(_shared_tasks):
                self._task_from_fun(fun, **opts)
            for module in (*self.conf.include, *self.conf.imports):
                importlib.import_module(module)
            self._discover()
            while self._unbound:
                self._unbound.pop(0).bind(self)

    # -- time ----------------------------------------------------------
    @property
    def timezone(self) -> tzinfo:
        tz = self.conf.timezone
        if tz:
            if isinstance(tz, str):
                from zoneinfo import ZoneInfo

                return ZoneInfo(tz)
            return tz
        if self.conf.enable_utc:
            return timezone.utc
        return datetime.now().astimezone().tzinfo

    def now(self) -> datetime:
        return datetime.now(timezone.utc).astimezone(self.timezone)

    # -- publishing ----------------------------------------------------
    def send_task(
        self,
        name: str,
        args: Any = None,
        kwargs: Any = None,
        countdown: float | None = None,
        eta: Any = None,
        task_id: str | None = None,
        expires: Any = None,
        queue: Any = None,
        priority: int | None = None,
        time_limit: float | None = None,
        soft_time_limit: float | None = None,
        ignore_result: bool | None = None,
        root_id: str | None = None,
        parent_id: str | None = None,
        retries: int = 0,
        shadow: str | None = None,
        task_type: Any = None,
        **options: Any,
    ) -> Any:
        """Publish a task message by name, as Celery 5.7's producer writes it."""
        self.finalize()
        args = list(args or ())
        kwargs = dict(kwargs or {})
        task_id = task_id or str(uuid.uuid4())
        routed = route(self.conf, name, args, kwargs, {"queue": queue, "priority": priority}, task=task_type)
        now = self.now()
        if countdown:
            eta = now + timedelta(seconds=countdown)
        # Naive datetimes go out as they are (Celery 5.7); workers read them as UTC.
        if isinstance(eta, datetime):
            eta = eta.isoformat()
        expires_in_ms = None
        if expires is not None:
            if isinstance(expires, (int, float)):
                expires = now + timedelta(seconds=expires)
            when = datetime.fromisoformat(expires) if isinstance(expires, str) else expires
            when = when if when.tzinfo else when.replace(tzinfo=timezone.utc)
            expires_in_ms = int(max((when - now).total_seconds(), 0) * 1000)
            if isinstance(expires, datetime):
                expires = expires.isoformat()
        if not root_id or not parent_id:
            parent = _state.get_current_worker_task()
            if parent:
                root_id = root_id or parent.request.root_id or parent.request.id
                parent_id = parent_id or parent.request.id
        try:
            self.client.send(
                {
                    "id": task_id,
                    "task": name,
                    "args": args,
                    "kwargs": kwargs,
                    "queue": routed["queue"],
                    "priority": routed.get("priority"),
                    "eta": eta,
                    "expires": expires,
                    "expires_in_ms": expires_in_ms,
                    "retries": retries,
                    "timelimit": [time_limit, soft_time_limit],
                    "root_id": root_id or task_id,
                    "parent_id": parent_id,
                    "argsrepr": _saferepr(tuple(args)),
                    "kwargsrepr": _saferepr(kwargs),
                    "origin": options.get("origin") or f"gen{os.getpid()}@{socket.gethostname()}",
                    "reply_to": options.get("reply_to") or _thread_reply_to(),
                    "ignore_result": bool(ignore_result),
                    "shadow": shadow,
                    "properties_origin": options.get("properties_origin"),
                }
            )
        except _native.EncodeError as exc:  # kombu's EncodeError, as Celery raises
            raise EncodeError(exc) from exc
        return self.AsyncResult(task_id)

    @property
    def client(self) -> Any:
        from burmese._client import client_for

        return client_for(self.conf)

    def AsyncResult(self, task_id: str, **kwargs: Any) -> Any:  # noqa: N802 - Celery's name
        from burmese.result import AsyncResult

        return AsyncResult(task_id, app=self, **kwargs)


def _signature(fun: Any, bound: bool) -> inspect.Signature | None:
    """What ``apply_async`` checks arguments against (Celery's ``head_from_fun``);
    a bound task's first parameter is ``self``."""
    try:
        sig = inspect.signature(fun)
    except (TypeError, ValueError):  # a builtin without a signature: unchecked
        return None
    if bound:
        sig = sig.replace(parameters=list(sig.parameters.values())[1:])
    return sig


def _setup_autoretry(task: Task) -> None:
    """Wrap ``run`` for ``autoretry_for`` (Celery's ``add_autoretry_behaviour``)."""
    from burmese.exceptions import Ignore, Retry

    autoretry_for = tuple(getattr(task, "autoretry_for", ()) or ())
    if not autoretry_for or hasattr(task, "_orig_run"):
        return
    dont_autoretry_for = tuple(getattr(task, "dont_autoretry_for", ()) or ())
    retry_kwargs = getattr(task, "retry_kwargs", {}) or {}
    retry_backoff = float(getattr(task, "retry_backoff", False))
    retry_backoff_max = int(getattr(task, "retry_backoff_max", 600))
    retry_jitter = getattr(task, "retry_jitter", True)

    @functools.wraps(task.run)
    def run(*args: Any, **kwargs: Any) -> Any:
        try:
            return task._orig_run(*args, **kwargs)
        except (Ignore, Retry):
            raise
        except dont_autoretry_for:
            raise
        except autoretry_for as exc:
            attempt = dict(retry_kwargs)
            if retry_backoff:
                attempt["countdown"] = backoff_interval(
                    int(max(1.0, retry_backoff)), task.request.retries, retry_backoff_max, retry_jitter
                )
            if hasattr(task, "override_max_retries"):
                attempt["max_retries"] = task.override_max_retries
            ret = task.retry(exc=exc, **attempt)
            if hasattr(task, "override_max_retries"):
                del task.override_max_retries
            raise ret

    task._orig_run, task.run = task.run, run


def backoff_interval(factor: int, retries: int, maximum: int, full_jitter: bool = False) -> int:
    """Celery's ``get_exponential_backoff_interval``."""
    countdown = min(maximum, factor * (2**retries))
    if full_jitter:
        countdown = random.randrange(countdown + 1)
    return max(0, countdown)


def _saferepr(value: Any) -> str:
    try:
        text = repr(value)
    except Exception:
        text = f"<unrepresentable {type(value).__name__}>"
    return text if len(text) <= ARGSREPR_MAXSIZE else text[: ARGSREPR_MAXSIZE - 3] + "..."


def _thread_reply_to() -> str:
    oid = getattr(_thread_oid, "value", None)
    if oid is None:
        oid = _thread_oid.value = str(uuid.uuid4())
    return oid


def _django_setup() -> None:
    """Celery's Django fixup: set Django up before importing task modules."""
    if not os.environ.get("DJANGO_SETTINGS_MODULE"):
        return
    try:
        import django
        from django.apps import apps
    except ImportError:
        return
    if not apps.ready and not apps.loading:
        django.setup()


def _django_app_names() -> list[str]:
    try:
        from django.apps import apps
        from django.conf import settings
    except ImportError:
        return []
    if not settings.configured:
        return []
    return [config.name for config in apps.get_app_configs()]


def _import_related(package: str, related_name: str) -> None:
    """Import ``package.related_name``; a package without that module is skipped."""
    module = f"{package}.{related_name}"
    try:
        importlib.import_module(module)
    except ModuleNotFoundError as e:
        if e.name not in (module, package):
            raise
