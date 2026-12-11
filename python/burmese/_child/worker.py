"""A worker process: up to N threads running jobs sent by the supervisor.

IPC is newline-delimited JSON (``_native.dumps``) over the supervisor's Unix
socket, never stdin/stdout, so task output can't corrupt it.

- worker -> supervisor: ``hello``, then one ``done`` per ``run``.
- supervisor -> worker: ``run``, ``drain``.

On ``drain`` or EOF the worker stops reading, finishes in-flight jobs and
returns 0. A job that escapes ``execute()`` with MemoryError, SystemExit or
KeyboardInterrupt still gets a FAILURE ``done``, flagged ``"drain": true`` so
the supervisor drains this process and forks a fresh one.
"""

from __future__ import annotations

import os
import resource
import socket
import sys
import threading
import traceback
from collections.abc import Callable, Iterator
from concurrent.futures import ThreadPoolExecutor
from typing import Any

from burmese import _native
from burmese._child import runner

# Exceptions after which this process shouldn't be trusted with more work.
FATAL = (MemoryError, SystemExit, KeyboardInterrupt)


def connect(path: str) -> socket.socket:
    sock = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
    sock.connect(path)
    return sock


def encode(frame: dict) -> bytes:
    return _native.dumps(frame) + b"\n"


class FrameBuffer:
    """Splits received bytes into decoded frames."""

    def __init__(self) -> None:
        self._buf = bytearray()

    def feed(self, data: bytes) -> list[Any]:
        self._buf += data
        frames = []
        while (end := self._buf.find(b"\n")) >= 0:
            line = bytes(self._buf[:end])
            del self._buf[: end + 1]
            if line.strip():
                frames.append(_native.loads(line))
        return frames


def read_frames(sock: socket.socket) -> Iterator[Any]:
    """Frames from ``sock`` until EOF (a reset counts as EOF)."""
    buf = FrameBuffer()
    while True:
        try:
            data = sock.recv(1 << 16)
        except OSError:
            return
        if not data:
            return
        yield from buf.feed(data)


def peak_rss_kib() -> int:
    """``ru_maxrss`` in KiB, as Celery measures it (macOS reports bytes)."""
    maxrss = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
    return maxrss // 1024 if sys.platform == "darwin" else maxrss


def serve(
    app: Any,
    socket_path: str,
    worker_id: int,
    threads: int,
    tasks: list[str] | None = None,
    options: dict[str, dict] | None = None,
) -> int:
    """Run jobs from the supervisor on ``threads`` threads until drained."""
    sock = connect(socket_path)
    lock = threading.Lock()

    def send(frame: dict) -> None:
        data = encode(frame)
        with lock:
            try:
                sock.sendall(data)
            except OSError:
                pass  # supervisor gone; we're about to see EOF

    hello: dict[str, Any] = {
        "type": "hello",
        "worker_id": worker_id,
        "pid": os.getpid(),
        "rss_kib": peak_rss_kib(),  # baseline: the app it was forked (or spawned) with
    }
    if tasks is not None:  # spawned workers stand in for the zygote's hello
        hello["tasks"] = tasks
        hello["options"] = options
    send(hello)

    pool = ThreadPoolExecutor(max_workers=max(1, threads), thread_name_prefix=f"burmese-w{worker_id}")
    try:
        for frame in read_frames(sock):
            kind = frame.get("type") if isinstance(frame, dict) else None
            if kind == "run":
                pool.submit(_run_job, app, frame["job"], send)
            elif kind == "drain":
                break
            else:
                print(f"burmese worker {worker_id}: ignoring frame {frame!r}", file=sys.stderr)
    finally:
        pool.shutdown(wait=True)
        sock.close()
    return 0


def _run_job(app: Any, job: dict, send: Callable[[dict], None]) -> None:
    """Thread wrapper: every ``run`` gets exactly one ``done``."""
    drain = False
    try:
        outcome = runner.execute(app, job)
    except BaseException as exc:  # noqa: BLE001 - a worker thread must never die silently
        outcome = _escaped(job, exc)
        drain = isinstance(exc, FATAL)
    frame: dict[str, Any] = {"type": "done", "outcome": outcome, "rss_kib": peak_rss_kib()}
    if drain:
        frame["drain"] = True
    try:
        encode(frame)
    except BaseException as exc:  # noqa: BLE001
        frame["outcome"] = _escaped(job, exc)
    send(frame)


def _escaped(job: dict, exc: BaseException) -> dict:
    return {
        "id": job.get("id") if isinstance(job, dict) else None,
        "state": "FAILURE",
        "result": None,
        "exception": runner._exception(exc),
        "traceback": "".join(traceback.format_exception(exc)),
    }
