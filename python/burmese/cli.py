"""The ``burmese`` command line (``burmese -A APP worker ...``).

This process loads the Celery app only to read its configuration; it never
runs tasks. Tasks run in worker processes forked from a zygote that the Rust
supervisor (``_native.run_worker``) starts.
"""

from __future__ import annotations

import argparse
import os
import signal
import socket
import sys
from datetime import timedelta
from typing import Any

REDIS_SCHEMES = ("redis://", "rediss://")


def _positive_int(value: str) -> int:
    n = int(value)
    if n < 1:
        raise argparse.ArgumentTypeError(f"must be at least 1, not {n}")
    return n


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="burmese", description="Burmese: a Rust drop-in replacement for the Celery worker."
    )
    parser.add_argument("-A", "--app", required=True, help="the Celery app, as for `celery -A`")
    commands = parser.add_subparsers(dest="command", required=True, metavar="COMMAND")

    worker = commands.add_parser("worker", help="consume and run tasks")
    worker.add_argument(
        "-Q", "--queues", help="comma-separated queues (default: task_default_queue)"
    )
    worker.add_argument(
        "-c",
        "--concurrency",
        type=_positive_int,
        help="total concurrent tasks (default: worker_concurrency, else processes × threads)",
    )
    worker.add_argument(
        "--processes", type=_positive_int, help="worker processes (default: CPU limit)"
    )
    worker.add_argument(
        "--threads",
        type=_positive_int,
        help="threads per process (default: ceil(concurrency / processes), else 8)",
    )
    worker.add_argument(
        "--start-method",
        choices=["fork", "spawn"],
        default="fork",
        help="fork workers from a preloaded zygote (default) or spawn fresh ones",
    )
    worker.add_argument(
        "-n", "--hostname", help="node name, e.g. worker1@%%h (default: burmese@<host>)"
    )
    worker.add_argument(
        "-l", "--loglevel", default="info", help="DEBUG, INFO, WARNING, ERROR (default: INFO)"
    )
    return parser


def _expand_hostname(name: str) -> str:
    """Celery's node name: ``foo`` means ``celery@foo``, and %h (host),
    %n (name part) and %d (domain) are expanded."""
    if "@" not in name:
        name = f"celery@{name}"
    host = socket.gethostname()
    shortname, _, domain = host.partition(".")
    return name.replace("%h", host).replace("%n", shortname).replace("%d", domain)


def _seconds(value: Any) -> float | None:
    if value is None:
        return None
    if isinstance(value, timedelta):
        return value.total_seconds()
    return float(value)


def _check_redis(kind: str, url: Any) -> str | None:
    """An error message unless ``url`` is a Redis URL.

    Only the scheme is ever echoed, never the rest (it may hold credentials).
    Unix-socket (``redis+socket://``, ``unix://``) and failover (``;``-joined)
    forms aren't supported.
    """
    if isinstance(url, str) and url.startswith(REDIS_SCHEMES) and ";" not in url:
        return None
    if not url:
        got = f"no {'broker_url' if kind == 'brokers' else 'result_backend'} set"
    elif isinstance(url, str) and "://" in url:
        got = f"{url.split('://', 1)[0]}://…"
    else:
        got = "an invalid URL"
    return f"Burmese supports only Redis {kind}; got {got}"


def worker_config(args: argparse.Namespace, conf: Any) -> dict[str, Any]:
    """The config dict for ``_native.run_worker`` from the CLI and ``app.conf``."""
    transport = conf.broker_transport_options or {}
    queues = (
        [q.strip() for q in args.queues.split(",") if q.strip()]
        if args.queues
        else [conf.task_default_queue]
    )
    return {
        "app": args.app,
        "python": sys.executable,
        "cwd": os.getcwd(),
        "concurrency": args.concurrency or conf.worker_concurrency or None,
        "processes": args.processes,
        "threads": args.threads,
        "start_method": args.start_method,
        "queues": queues,
        "hostname": _expand_hostname(args.hostname) if args.hostname else None,
        "broker_url": conf.broker_url,
        "result_backend": conf.result_backend or None,
        "visibility_timeout": _seconds(transport.get("visibility_timeout")),
        # Unset: Burmese's defaults (10 s response, 5 s connect), not redis-rs's
        # 0.5 s / 1 s. The result backend's are Celery's (redis_socket_timeout
        # defaults to 120 s).
        "socket_timeout": _seconds(transport.get("socket_timeout")),
        "socket_connect_timeout": _seconds(transport.get("socket_connect_timeout")),
        "result_socket_timeout": _seconds(conf.redis_socket_timeout),
        "result_socket_connect_timeout": _seconds(conf.redis_socket_connect_timeout),
        "result_expires": _seconds(conf.result_expires),
        "max_memory_per_child": conf.worker_max_memory_per_child,
        "max_tasks_per_child": conf.worker_max_tasks_per_child,
        "log_level": args.loglevel,
    }


def run_worker(args: argparse.Namespace) -> int:
    from burmese import _native
    from burmese._app import load_app

    # As `celery -A` does: the app is importable from the current directory,
    # also when run as the `burmese` console script (which doesn't add it).
    cwd = os.getcwd()
    if cwd not in sys.path:
        sys.path.insert(0, cwd)
    try:
        app = load_app(args.app)
    except KeyboardInterrupt:
        return 130
    conf = app.conf
    checks = [("brokers", conf.broker_url)]
    if conf.result_backend:  # unset: results aren't stored (Celery's DisabledBackend)
        checks.append(("result backends", conf.result_backend))
    for kind, url in checks:
        error = _check_redis(kind, url)
        if error:
            print(f"error: {error}", file=sys.stderr)
            return 1
    try:
        config = worker_config(args, conf)
    except (TypeError, ValueError) as e:
        print(f"error: invalid configuration: {e}", file=sys.stderr)
        return 1

    # The Rust supervisor handles SIGINT/SIGTERM itself (first: warm shutdown,
    # second: cold). Python's own SIGINT handler would still be called after
    # Rust's (tokio chains to a previously installed C handler) and raise
    # KeyboardInterrupt once run_worker returns. SIG_IGN is never chained, so
    # Ctrl-C reaches only the Rust handler and ends in a clean exit.
    previous = signal.signal(signal.SIGINT, signal.SIG_IGN)
    try:
        _native.run_worker(config)
    except (RuntimeError, ValueError) as e:
        print(f"error: {e}", file=sys.stderr)
        return 1
    finally:
        signal.signal(signal.SIGINT, previous)
    return 0


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    if args.command == "worker":
        return run_worker(args)
    raise AssertionError(args.command)  # argparse rejects anything else
