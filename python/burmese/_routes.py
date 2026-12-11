"""``task_routes``, as Celery's router reads it (``celery.app.routes``)."""

from __future__ import annotations

import fnmatch
import re
from collections.abc import Mapping
from typing import Any


def _destination(route: Any) -> dict[str, Any]:
    """A route value: a queue name, or a dict whose ``queue`` may be a ``Queue``."""
    if route is None:
        return {}
    if isinstance(route, str):
        return {"queue": route}
    route = dict(route)
    queue = route.get("queue")
    if queue is not None and not isinstance(queue, str):
        route["queue"] = queue.name
    return route


class _MapRoute:
    def __init__(self, routes: Any):
        items = routes.items() if isinstance(routes, Mapping) else routes
        self.exact: dict[str, Any] = {}
        self.patterns: list[tuple[re.Pattern, Any]] = []
        for key, value in items:
            if isinstance(key, re.Pattern):
                self.patterns.append((key, value))
            elif "*" in key:
                self.patterns.append((re.compile(fnmatch.translate(key)), value))
            else:
                self.exact[key] = value

    def __call__(self, name: str, *args: Any, **kwargs: Any) -> Any:
        if name in self.exact:
            return self.exact[name]
        for regex, value in self.patterns:
            if regex.match(name):
                return value
        return None


def _routers(routes: Any) -> list[Any]:
    if routes is None:
        return []
    if not isinstance(routes, (list, tuple)):
        routes = (routes,)
    return [_MapRoute(r) if isinstance(r, (Mapping, list, tuple)) else r for r in routes]


def route(conf: Any, name: str, args: Any, kwargs: Any, options: dict[str, Any], task: Any = None) -> dict[str, Any]:
    """``options`` with ``queue`` (a name) and maybe ``priority`` filled in:
    explicit options win, then the first matching route, then ``task_default_queue``."""
    options = {k: v for k, v in _destination(options).items() if v is not None}
    for router in _routers(conf.task_routes):
        found = router(name, args, kwargs or {}, options, task=task)
        if found is not None:
            options = {**_destination(found), **options}
            break
    options.setdefault("queue", conf.task_default_queue)
    return options
