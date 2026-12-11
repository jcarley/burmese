"""This process's ``_native.Client``, created on first use.

A client holds a Tokio runtime and Redis connections, which a forked child
can't use: the cache is per process id. A parent's client inherited by a fork
is kept (never dropped: its runtime's threads don't exist in the child) and
never used. The zygote never calls this (it must stay thread- and socket-free).
"""

from __future__ import annotations

import os
import threading
from typing import Any

_lock = threading.Lock()
_pid: int | None = None
_clients: dict[tuple, Any] = {}
_orphans: list[Any] = []


def client_for(conf: Any) -> Any:
    """The client for ``conf`` (anything ``burmese.cli.redis_config`` reads)."""
    global _pid
    from burmese.cli import redis_config

    config = redis_config(conf)
    key = (config["broker_url"], config["result_backend"])
    with _lock:
        if _pid != os.getpid():
            _orphans.extend(_clients.values())
            _clients.clear()
            _pid = os.getpid()
        client = _clients.get(key)
        if client is None:
            from burmese import _native

            client = _clients[key] = _native.Client(config)
        return client
