"""The zygote and worker processes (``python -m burmese._child``), driven over
the IPC socket by a minimal supervisor written in Python."""

import os
import queue
import shutil
import signal
import socket
import subprocess
import sys
import tempfile
import threading
import time
import uuid

import psutil
import pytest

from burmese import _native

sys.path.insert(0, os.path.dirname(__file__))
from workers import APP_DIR  # noqa: E402

EOF = object()


def job(name, args=(), kwargs=None, task_id=None):
    task_id = task_id or str(uuid.uuid4())
    return {
        "id": task_id,
        "task": name,
        "args": list(args),
        "kwargs": kwargs or {},
        "request": {
            "id": task_id,
            "task": name,
            "root_id": task_id,
            "parent_id": None,
            "group": None,
            "retries": 0,
            "delivery_info": {"exchange": "", "routing_key": "celery", "priority": 0, "redelivered": False},
            "hostname": "burmese@test",
        },
    }


class Conn:
    """One accepted connection; a thread queues its decoded frames (EOF at the end)."""

    def __init__(self, sock, server):
        self.sock = sock
        self.frames = queue.Queue()
        self.hello = None
        self._server = server
        threading.Thread(target=self._read, daemon=True).start()

    def _read(self):
        f = self.sock.makefile("rb")
        try:
            for line in f:
                frame = _native.loads(line)
                if self.hello is None:
                    self.hello = frame
                    self._server.route(self)
                else:
                    self.frames.put(frame)
        except OSError:
            pass
        finally:
            self.frames.put(EOF)

    def send(self, frame):
        self.sock.sendall(_native.dumps(frame) + b"\n")

    def recv(self, timeout=10):
        return self.frames.get(timeout=timeout)

    def run(self, j):
        self.send({"type": "run", "job": j})

    def close(self):
        try:
            self.sock.shutdown(socket.SHUT_RDWR)
        except OSError:
            pass
        self.sock.close()


class Server:
    """Listens on a Unix socket and routes connections by their first frame."""

    def __init__(self, path):
        self.path = path
        self.lsock = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        self.lsock.bind(path)
        self.lsock.listen()
        self.zygotes = queue.Queue()
        self.workers = {}
        self.conns = []
        self._lock = threading.Lock()
        threading.Thread(target=self._accept, daemon=True).start()

    def _accept(self):
        while True:
            try:
                sock, _ = self.lsock.accept()
            except OSError:
                return
            with self._lock:
                self.conns.append(Conn(sock, self))

    def route(self, conn):
        if conn.hello["type"] == "zygote_hello":
            self.zygotes.put(conn)
        else:
            self.worker_queue(conn.hello["worker_id"]).put(conn)

    def worker_queue(self, worker_id):
        with self._lock:
            return self.workers.setdefault(worker_id, queue.Queue())

    def worker(self, worker_id, timeout=15):
        return self.worker_queue(worker_id).get(timeout=timeout)

    def close(self):
        self.lsock.close()
        with self._lock:
            for c in self.conns:
                c.close()


class Child:
    """A ``python -m burmese._child`` process plus the Python supervisor socket."""

    def __init__(self, mode, tmp_path, extra=()):
        self.dir = tempfile.mkdtemp(prefix="bz-")  # sun_path is ~104 bytes on macOS
        self.server = Server(os.path.join(self.dir, "s"))
        self.log_path = tmp_path / f"{mode}.log"
        with open(self.log_path, "wb") as log:
            self.proc = subprocess.Popen(
                [sys.executable, "-m", "burmese._child", mode, "--app", "proj", "--socket", self.server.path, *extra],
                cwd=APP_DIR,
                stdout=log,
                stderr=subprocess.STDOUT,
                stdin=subprocess.DEVNULL,
                start_new_session=True,  # teardown can kill the whole group
            )

    def log(self):
        return self.log_path.read_text(errors="replace")

    def stop(self):
        self.server.close()  # EOF: the zygote exits, workers finish and exit
        try:
            self.proc.wait(timeout=15)
        except subprocess.TimeoutExpired:
            self.proc.kill()
            self.proc.wait()
        deadline = time.monotonic() + 15
        while time.monotonic() < deadline:
            try:
                os.killpg(self.proc.pid, 0)
            except ProcessLookupError:
                break
            time.sleep(0.05)
        else:
            os.killpg(self.proc.pid, signal.SIGKILL)
            pytest.fail("worker processes outlived their supervisor socket")
        shutil.rmtree(self.dir, ignore_errors=True)


class Zygote(Child):
    def __init__(self, tmp_path):
        super().__init__("zygote", tmp_path)
        deadline = time.monotonic() + 60
        while True:
            try:
                self.conn = self.server.zygotes.get(timeout=0.1)
                break
            except queue.Empty:
                if self.proc.poll() is not None or time.monotonic() > deadline:
                    self.stop()
                    pytest.fail(f"zygote never said hello:\n{self.log()}")
        self.hello = self.conn.hello

    def fork(self, worker_id, threads=1):
        self.conn.send({"type": "fork", "worker_id": worker_id, "threads": threads})
        forked = self.conn.recv()
        assert forked["type"] == "forked", forked
        assert forked["worker_id"] == worker_id
        w = self.server.worker(worker_id)
        hello = dict(w.hello)
        rss = hello.pop("rss_kib")
        assert hello == {"type": "hello", "worker_id": worker_id, "pid": forked["pid"]}
        # Its baseline: the zygote's app, shared copy-on-write, counts from the start.
        assert isinstance(rss, int) and rss > 1024
        return w


@pytest.fixture
def zygote(tmp_path):
    z = Zygote(tmp_path)
    yield z
    z.stop()


def done(conn, timeout=10):
    frame = conn.recv(timeout=timeout)
    assert frame is not EOF, "worker hung up"
    assert frame["type"] == "done", frame
    assert isinstance(frame["rss_kib"], int) and frame["rss_kib"] > 1024
    return frame["outcome"]


def test_zygote_hello_lists_tasks(zygote):
    assert zygote.hello["pid"] == zygote.proc.pid
    assert "sampleapp.tasks.add" in zygote.hello["tasks"]
    assert isinstance(zygote.hello["rss_kib"], int) and zygote.hello["rss_kib"] > 1024


def test_zygote_is_single_threaded(zygote):
    assert psutil.Process(zygote.proc.pid).num_threads() == 1


def test_workers_are_forked_from_zygote(zygote):
    w0 = zygote.fork(0)
    w1 = zygote.fork(1)
    for w in (w0, w1):
        assert psutil.Process(w.hello["pid"]).ppid() == zygote.proc.pid
    assert w0.hello["pid"] != w1.hello["pid"]


def test_runs_job(zygote):
    w = zygote.fork(0)
    j = job("sampleapp.tasks.add", (2, 3))
    w.run(j)
    out = done(w)
    assert out == {"id": j["id"], "state": "SUCCESS", "result": 5, "exception": None, "traceback": None}


def test_threads_run_concurrently_in_one_worker(zygote):
    w = zygote.fork(0, threads=4)
    start = time.monotonic()
    for _ in range(4):
        w.run(job("sampleapp.tasks.sleep_for", (1,)))
    outs = [done(w) for _ in range(4)]
    assert time.monotonic() - start < 1.8
    assert all(o["state"] == "SUCCESS" for o in outs)


def test_concurrent_bound_requests_isolated(zygote):
    w = zygote.fork(0, threads=2)
    w.run(job("sampleapp.tasks.whoami", (0.5,), task_id="A"))
    w.run(job("sampleapp.tasks.whoami", (0.5,), task_id="B"))
    results = {o["id"]: o["result"] for o in (done(w), done(w))}
    assert results == {"A": ["A", 0], "B": ["B", 0]}


def test_drain_finishes_in_flight(zygote):
    w = zygote.fork(0)
    j = job("sampleapp.tasks.sleep_for", (1,))
    w.run(j)
    w.send({"type": "drain"})
    out = done(w)
    assert (out["id"], out["state"]) == (j["id"], "SUCCESS")
    assert w.recv() is EOF
    exited = zygote.conn.recv()
    assert exited == {"type": "exited", "worker_id": 0, "pid": w.hello["pid"], "exitcode": 0, "signal": None}


def test_eof_drains_worker(zygote):
    w = zygote.fork(0)
    w.run(job("sampleapp.tasks.sleep_for", (0.5,)))
    w.close()
    exited = zygote.conn.recv()
    assert (exited["type"], exited["exitcode"]) == ("exited", 0)


def test_print_heavy_task(zygote):
    w = zygote.fork(0, threads=2)
    w.run(job("sampleapp.tasks.noisy"))
    w.run(job("sampleapp.tasks.add", (1, 1)))
    results = sorted(str(done(w, timeout=30)["result"]) for _ in range(2))
    assert results == ["2", "quiet"]
    w.run(job("sampleapp.tasks.add", (2, 3)))
    assert done(w)["result"] == 5


def test_worker_death_reported_by_zygote(zygote):
    w = zygote.fork(0)
    w.run(job("sampleapp.tasks.die"))
    assert w.recv() is EOF
    exited = zygote.conn.recv()
    assert exited == {"type": "exited", "worker_id": 0, "pid": w.hello["pid"], "exitcode": 1, "signal": None}


def test_killed_worker_reports_signal(zygote):
    w = zygote.fork(3)
    os.kill(w.hello["pid"], signal.SIGKILL)
    exited = zygote.conn.recv()
    assert (exited["worker_id"], exited["exitcode"], exited["signal"]) == (3, None, signal.SIGKILL)


def test_fork_again_after_exit(zygote):
    w = zygote.fork(0)
    w.send({"type": "drain"})
    assert zygote.conn.recv()["type"] == "exited"
    w2 = zygote.fork(0)
    w2.run(job("sampleapp.tasks.add", (1, 2)))
    assert done(w2)["result"] == 3


def test_fatal_exception_fails_job_and_drains(zygote):
    # R11: SystemExit escaping task code is a FAILURE, and the worker asks to be drained.
    w = zygote.fork(0, threads=2)
    j = job("sampleapp.tasks.sys_exit", (3,))
    w.run(j)
    frame = w.recv()
    assert frame["type"] == "done" and frame["drain"] is True
    out = frame["outcome"]
    assert out["id"] == j["id"] and out["state"] == "FAILURE"
    assert out["exception"] == {"exc_type": "SystemExit", "exc_message": [3], "exc_module": "builtins"}
    assert "SystemExit" in out["traceback"]
    # Jobs sent before the supervisor's drain still run.
    w.run(job("sampleapp.tasks.add", (1, 1)))
    assert done(w)["result"] == 2
    w.send({"type": "drain"})
    assert w.recv() is EOF
    assert zygote.conn.recv()["exitcode"] == 0


def test_zygote_ignores_sigint(zygote):
    os.kill(zygote.proc.pid, signal.SIGINT)
    time.sleep(0.3)
    assert zygote.proc.poll() is None
    w = zygote.fork(0)
    os.kill(w.hello["pid"], signal.SIGINT)
    w.run(job("sampleapp.tasks.add", (1, 1)))
    assert done(w)["result"] == 2


def test_zygote_exits_on_eof(zygote):
    zygote.conn.close()
    assert zygote.proc.wait(timeout=10) == 0


def test_spawn_worker_mode(tmp_path):
    c = Child("worker", tmp_path, extra=("--worker-id", "2", "--threads", "2"))
    try:
        w = c.server.worker(2, timeout=60)
        assert w.hello["pid"] == c.proc.pid
        assert "sampleapp.tasks.add" in w.hello["tasks"]
        w.run(job("sampleapp.tasks.add", (4, 5)))
        assert done(w)["result"] == 9
        w.send({"type": "drain"})
        assert c.proc.wait(timeout=10) == 0
    finally:
        c.stop()


def test_bad_app_exits_nonzero(tmp_path):
    d = tempfile.mkdtemp(prefix="bz-")
    try:
        proc = subprocess.run(
            [sys.executable, "-m", "burmese._child", "zygote", "--app", "no_such_app", "--socket", os.path.join(d, "s")],
            cwd=APP_DIR,
            capture_output=True,
            timeout=60,
        )
    finally:
        shutil.rmtree(d, ignore_errors=True)
    assert proc.returncode != 0
    assert b"no_such_app" in proc.stderr
