"""The zygote: load the app once, then fork worker processes on request.

The zygote stays single-threaded and holds no sockets but its control socket,
so forking it is safe and the children share its (frozen) heap copy-on-write.

- zygote -> supervisor: ``zygote_hello``, ``forked``, ``exited``.
- supervisor -> zygote: ``fork``.

Workers are the zygote's children, so only the zygote can ``waitpid`` them:
it reaps on SIGCHLD and reports ``exited``. It exits when its socket hits EOF.
"""

from __future__ import annotations

import gc
import os
import random
import select
import signal
import socket
import sys
import threading
import traceback
from typing import Any

from burmese._app import load_app, setup_logging, task_options
from burmese._child import worker
from burmese._child.worker import FrameBuffer, connect, encode


def main(app_spec: str, socket_path: str, loglevel: str = "WARNING") -> int:
    app = load_app(app_spec)
    setup_logging(app, loglevel)  # before forking: workers inherit it
    tasks = sorted(app.tasks.keys())
    options = task_options(app)
    _close_django_connections()
    gc.collect()
    gc.freeze()  # keep the shared heap out of the children's GC passes (CoW)
    if threading.active_count() != 1:
        names = [t.name for t in threading.enumerate()]
        print(f"burmese zygote: threads running before fork: {names}", file=sys.stderr)

    sock = connect(socket_path)
    # SIGCHLD only wakes the select loop; reaping and writing happen in the loop
    # so `exited` can't interleave with a half-written `forked`.
    wake_r, wake_w = os.pipe()
    os.set_blocking(wake_r, False)
    os.set_blocking(wake_w, False)
    signal.set_wakeup_fd(wake_w, warn_on_full_buffer=False)
    signal.signal(signal.SIGCHLD, lambda *_: None)

    hello = {"type": "zygote_hello", "pid": os.getpid(), "tasks": tasks, "rss_kib": worker.peak_rss_kib(),
             "options": options}
    sock.sendall(encode(hello))
    children: dict[int, int] = {}  # pid -> worker_id
    buf = FrameBuffer()
    while True:
        readable, _, _ = select.select([sock, wake_r], [], [])
        if wake_r in readable:
            _drain_pipe(wake_r)
            _reap(sock, children)
        if sock in readable:
            try:
                data = sock.recv(1 << 16)
            except OSError:
                data = b""
            if not data:
                return 0
            for frame in buf.feed(data):
                if isinstance(frame, dict) and frame.get("type") == "fork":
                    worker_id, threads = frame["worker_id"], frame["threads"]
                    pid = _fork(app, socket_path, worker_id, threads, sock, (wake_r, wake_w))
                    children[pid] = worker_id
                    sock.sendall(encode({"type": "forked", "worker_id": worker_id, "pid": pid}))
                else:
                    print(f"burmese zygote: ignoring frame {frame!r}", file=sys.stderr)


def _fork(app: Any, socket_path: str, worker_id: int, threads: int, sock: socket.socket, wake: tuple) -> int:
    sys.stdout.flush()
    sys.stderr.flush()
    pid = os.fork()
    if pid:
        return pid
    # Child: never return into the zygote loop.
    code = 1
    try:
        signal.set_wakeup_fd(-1)
        signal.signal(signal.SIGCHLD, signal.SIG_DFL)
        for fd in wake:
            os.close(fd)
        sock.close()
        random.seed()
        _run_after_forkers()
        code = worker.serve(app, socket_path, worker_id, threads)
    except BaseException:  # noqa: BLE001
        traceback.print_exc()
    finally:
        try:
            sys.stdout.flush()
            sys.stderr.flush()
        finally:
            os._exit(code)
    return 0  # unreachable


def _run_after_forkers() -> None:
    """Run billiard's ``register_after_fork`` hooks, as billiard's own
    ``Process`` does in a forked child: kombu and Celery use them to drop
    connection pools and other state that must not be shared across a fork.
    Each hook's exceptions are caught (and logged) by billiard."""
    try:
        from billiard.util import _run_after_forkers as run
    except ImportError:  # also a billiard without it
        return
    run()


def _reap(sock: socket.socket, children: dict[int, int]) -> None:
    while True:
        try:
            pid, status = os.waitpid(-1, os.WNOHANG)
        except ChildProcessError:
            return
        if pid == 0:
            return
        worker_id = children.pop(pid, None)
        if worker_id is None:
            continue
        if os.WIFSIGNALED(status):
            exitcode, sig = None, os.WTERMSIG(status)
        else:
            exitcode, sig = os.WEXITSTATUS(status), None
        frame = {"type": "exited", "worker_id": worker_id, "pid": pid, "exitcode": exitcode, "signal": sig}
        sock.sendall(encode(frame))


def _drain_pipe(fd: int) -> None:
    try:
        while os.read(fd, 512):
            pass
    except BlockingIOError:
        pass


def _close_django_connections() -> None:
    """Workers must not inherit (and share) the zygote's DB sockets."""
    try:
        from django.conf import settings

        if not settings.configured:
            return
        from django.db import connections
    except ImportError:
        return
    connections.close_all()
