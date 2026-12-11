"""The ``burmese`` command line (``burmese -A APP worker ...``).

This process loads the app (Burmese's or Celery's) only to read its configuration, then
re-execs into ``burmese._supervise`` (the Rust supervisor, without the app).
Tasks run in worker processes forked from a zygote that the supervisor starts.
"""

from __future__ import annotations

import argparse
import json
import os
import signal
import socket
import sys
import tempfile
import weakref
from datetime import timedelta
from typing import Any, NoReturn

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
        "-Q", "--queues", help="comma-separated queues (default: task_queues, else task_default_queue)"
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
        "-l",
        "--loglevel",
        default="warning",
        help="DEBUG, INFO, WARNING, ERROR (default: WARNING, as Celery)",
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


# kombu's Redis `broker_transport_options` (kombu.transport.redis.Channel
# .from_transport_options), by what Burmese does with them.
TRANSPORT_OPTIONS_USED = {
    "visibility_timeout",
    "priority_steps",
    "sep",
    "socket_timeout",
    "socket_connect_timeout",
}
# Ignored without a word: they tune connections, publishing or fanout (which
# Burmese doesn't use), never key names or delivery semantics.
TRANSPORT_OPTIONS_HARMLESS = {
    "socket_keepalive",
    "socket_keepalive_options",
    "retry_on_timeout",
    "health_check_interval",
    "max_connections",
    "client_name",
    "fanout_prefix",
    "fanout_patterns",
    "deadletter_queue",
    "unacked_mutex_expire",
    "unacked_restore_limit",
    "unacked_restore_interval",
    "unacked_restore_throttle",
    "polling_interval",
    "max_retries",
    "interval_start",
    "interval_step",
    "interval_max",
}
# Change the Redis keys kombu reads and writes: Burmese would consume the wrong
# keys, or none, without a word.
TRANSPORT_OPTIONS_REJECTED = {
    "global_keyprefix",
    "unacked_key",
    "unacked_index_key",
    "unacked_mutex_key",
}
# Accepted only at kombu's default value.
TRANSPORT_OPTIONS_DEFAULT_ONLY = {
    "queue_order_strategy": "round_robin",
    "ack_emulation": True,
    "body_encoding": "base64",
}


def _check_transport_options(options: dict[str, Any]) -> None:
    """Raise ``ValueError`` for options Burmese can't honor; warn about unknown ones.

    Options that change Redis key names or delivery semantics fail at startup.
    Anything else Burmese doesn't know (AMQP-only settings such as
    ``confirm_publish``, leftovers) is ignored with a warning, as Celery
    ignores keys its transport doesn't use.
    """
    bad, unknown = [], []
    for key, value in options.items():
        if key in TRANSPORT_OPTIONS_USED or key in TRANSPORT_OPTIONS_HARMLESS:
            continue
        if key in TRANSPORT_OPTIONS_DEFAULT_ONLY:
            if value != TRANSPORT_OPTIONS_DEFAULT_ONLY[key]:
                bad.append(key)
        elif key in TRANSPORT_OPTIONS_REJECTED:
            bad.append(key)
        else:
            unknown.append(key)
    if bad:
        raise ValueError(
            f"broker_transport_options {', '.join(sorted(bad))} not supported by Burmese "
            "(it would read different Redis keys or deliver differently than Celery)"
        )
    if unknown:
        print(
            f"warning: broker_transport_options {', '.join(sorted(unknown))} "
            "unknown to Burmese's Redis transport; ignored",
            file=sys.stderr,
        )


# Celery task options Burmese doesn't honor (not planned yet). Read from each
# task, so `task_*` config, `task_annotations` and `@app.task(...)` all count.
UNSUPPORTED_TASK_OPTIONS = ("retry_on_worker_lost",)
# Celery 5.5+ worker settings Burmese doesn't honor, with the value that means
# "off" (a key missing on older Celery reads as that value).
UNSUPPORTED_WORKER_SETTINGS = {
    "worker_soft_shutdown_timeout": 0.0,
    "worker_eta_task_limit": None,
}
# Celery signals Burmese never sends (roadmap: signals iteration).
UNSUPPORTED_SIGNALS = (
    "task_received",
    "task_prerun",
    "task_postrun",
    "task_success",
    "task_failure",
    "task_retry",
    "task_revoked",
    "task_rejected",
    "task_unknown",
    "task_internal_error",
    "celeryd_init",
    "celeryd_after_setup",
    "worker_init",
    "worker_ready",
    "worker_process_init",
    "worker_process_shutdown",
    "worker_shutting_down",
    "worker_shutdown",
)


def _unsupported_settings(app: Any) -> list[str]:
    """What the app relies on that Burmese ignores, one line each.

    Silently ignoring these would change delivery or shutdown without a word.
    """
    from burmese._compat import for_app

    found = []
    user_tasks = {n: t for n, t in app.tasks.items() if not n.startswith("celery.")}
    for option in UNSUPPORTED_TASK_OPTIONS:
        names = sorted(n for n, t in user_tasks.items() if getattr(t, option, None))
        if names:
            more = f", +{len(names) - 3} more" if len(names) > 3 else ""
            found.append(f"{option} (tasks: {', '.join(names[:3])}{more})")
    for key, off in UNSUPPORTED_WORKER_SETTINGS.items():
        value = app.conf.get(key, off)
        if value != off:
            found.append(f"{key} = {value}")
    hooked = for_app(app).signals_hooked(app)
    if hooked:
        found.append(f"receivers of signals Burmese doesn't send: {', '.join(hooked)}")
    return found


def celery_signals_hooked(app: Any) -> list[str]:
    """The Celery signals Burmese never sends that have app receivers."""
    from celery import signals

    return [s for s in UNSUPPORTED_SIGNALS if _app_receivers(getattr(signals, s))]


def _app_receivers(signal: Any) -> list[Any]:
    """``signal``'s live receivers, minus Celery's own (its Django fixup
    connects ``worker_init``; Burmese does that work itself)."""
    found = []
    for _, receiver in signal.receivers:
        if isinstance(receiver, weakref.ref):
            receiver = receiver()
        if receiver is not None and not getattr(receiver, "__module__", "").startswith("celery."):
            found.append(receiver)
    return found


def redis_config(conf: Any, queues: Any = None) -> dict[str, Any]:
    """The queues, broker and result backend settings from ``app.conf``.

    Shared by the worker and the dashboard, so both use the same Redis keys
    and task-record TTL. ``queues`` are the queue names (Celery's
    ``app.amqp.queues``); empty means ``task_default_queue``.
    """
    transport = dict(conf.broker_transport_options or {})
    _check_transport_options(transport)
    names = list(queues) if queues else [conf.task_default_queue]
    names = list(dict.fromkeys(q for q in names if q))  # dedupe, keep order
    priority_steps = transport.get("priority_steps")
    return {
        "queues": names,
        "broker_url": conf.broker_url,
        "result_backend": conf.result_backend or None,
        "visibility_timeout": _seconds(transport.get("visibility_timeout")),
        "priority_steps": None if priority_steps is None else [int(s) for s in priority_steps],
        "sep": transport.get("sep"),
        # Unset: Burmese's defaults (10 s response, 5 s connect), not redis-rs's
        # 0.5 s / 1 s. The result backend's are Celery's (redis_socket_timeout
        # defaults to 120 s).
        "socket_timeout": _seconds(transport.get("socket_timeout")),
        "socket_connect_timeout": _seconds(transport.get("socket_connect_timeout")),
        "result_socket_timeout": _seconds(conf.redis_socket_timeout),
        "result_socket_connect_timeout": _seconds(conf.redis_socket_connect_timeout),
        "result_expires": _seconds(conf.result_expires),
    }


def worker_config(
    args: argparse.Namespace, conf: Any, queues: Any = None
) -> dict[str, Any]:
    """The config dict for ``_native.run_worker`` from the CLI and ``app.conf``.

    ``queues`` are the names to consume when ``-Q`` isn't given: Celery's
    ``app.amqp.queues`` (``task_queues``, else ``task_default_queue``).
    """
    if args.queues:
        queues = [q.strip() for q in args.queues.split(",")]
    return {
        **redis_config(conf, queues),
        "app": args.app,
        "python": sys.executable,
        "cwd": os.getcwd(),
        "concurrency": args.concurrency or conf.worker_concurrency or None,
        "processes": args.processes,
        "threads": args.threads,
        "start_method": args.start_method,
        "hostname": _expand_hostname(args.hostname) if args.hostname else None,
        "max_memory_per_child": conf.worker_max_memory_per_child,
        "max_tasks_per_child": conf.worker_max_tasks_per_child,
        # Celery 5.3+: unset falls back to broker_connection_retry.
        "connection_retry_on_startup": bool(
            conf.broker_connection_retry
            if conf.broker_connection_retry_on_startup is None
            else conf.broker_connection_retry_on_startup
        ),
        "connection_max_retries": conf.broker_connection_max_retries,
        "log_level": args.loglevel,
    }


def run_worker(args: argparse.Namespace) -> int:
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
    unsupported = _unsupported_settings(app)
    if unsupported:
        print(
            "warning: Burmese ignores these for now (see docs/operations.md):\n  "
            + "\n  ".join(unsupported),
            file=sys.stderr,
        )
    try:
        from burmese._compat import for_app

        config = json.dumps(worker_config(args, conf, for_app(app).queues(app))).encode()
    except (TypeError, ValueError) as e:
        print(f"error: invalid configuration: {e}", file=sys.stderr)
        return 1
    _exec_supervisor(config)
    raise AssertionError("unreachable: exec returned")


def _exec_supervisor(config: bytes) -> NoReturn:
    """Replace this process (same PID, so signals and PID 1 behave the same)
    with ``burmese._supervise``, which doesn't hold the app this one loaded."""
    # The config goes through an unlinked file inherited across exec: never
    # argv or env, where the broker URL's credentials would be visible.
    f = tempfile.TemporaryFile()
    f.write(config)
    f.flush()
    f.seek(0)
    fd = f.fileno()
    os.set_inheritable(fd, True)
    # The Rust supervisor handles SIGINT/SIGTERM itself (first: warm shutdown,
    # second: cold) and SIGQUIT (cold). A Python SIGINT handler would be chained after Rust's and
    # raise KeyboardInterrupt on exit. SIG_IGN survives exec, and Python
    # installs no handler of its own when SIGINT starts ignored, so Ctrl-C
    # reaches only the Rust handler.
    signal.signal(signal.SIGINT, signal.SIG_IGN)
    sys.stdout.flush()
    sys.stderr.flush()
    argv = [sys.executable, "-m", "burmese._supervise", "--config-fd", str(fd)]
    os.execv(sys.executable, argv)


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    if args.command == "worker":
        return run_worker(args)
    raise AssertionError(args.command)  # argparse rejects anything else
