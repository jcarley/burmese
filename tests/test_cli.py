"""The `burmese -A proj worker` CLI: config, sizing, running tasks, signals."""

import json
import os
import re
import signal
import subprocess
import sys

import psutil
import pytest

from burmese import cli

sys.path.insert(0, os.path.dirname(__file__))
from conftest import needs_celery  # noqa: E402
from workers import APP_DIR, CELERY_APP, start_burmese_worker, stop_worker, wait_for  # noqa: E402


def _tasks():
    from sampleapp import tasks

    return tasks


@pytest.fixture
def burmese(tmp_path, django_app):
    """Starts Burmese workers (waiting for readiness) and always tears them down."""
    procs = []

    def start(**kw):
        log_path = tmp_path / f"burmese-{len(procs)}.log"
        proc = start_burmese_worker(log_path=log_path, **kw)
        proc.log_path = log_path
        procs.append(proc)
        return proc

    yield start
    for proc in procs:
        stop_worker(proc)


def _log(proc):
    return proc.log_path.read_text(errors="replace")


def _assert_clean_exit_log(proc):
    log = _log(proc)
    assert "Traceback" not in log, log
    assert "KeyboardInterrupt" not in log, log


def test_rejects_non_redis_broker(django_app):
    # The override reaches only the subprocess; this process keeps its env.
    env = {**os.environ, "BURMESE_TEST_REDIS_URL": "amqp://guest:secret@x//"}
    r = subprocess.run(
        [sys.executable, "-m", "burmese", "-A", "proj", "worker"],
        cwd=APP_DIR,
        env=env,
        capture_output=True,
        text=True,
        timeout=60,
    )
    assert r.returncode != 0
    assert "only Redis" in r.stderr, r.stderr
    assert "secret" not in r.stderr  # credentials aren't echoed
    assert "Traceback" not in r.stderr, r.stderr


def test_sizing_flags(burmese):
    proc = burmese(concurrency=None, extra_args=["--processes", "2", "--threads", "3"])
    assert "2 × 3" in _log(proc)
    [zygote] = psutil.Process(proc.pid).children()

    def two_workers():
        return len(zygote.children()) == 2

    wait_for(two_workers, timeout=15)


def test_worker_starts_and_runs_add(burmese):
    burmese()
    assert _tasks().add.delay(2, 3).get(timeout=15) == 5


def test_ctrl_c_lets_running_task_finish(burmese, redis_client):
    proc = burmese()
    res = _tasks().sleep_for.delay(3)

    def started():
        return redis_client.hget(f"burmese:task:{res.id}", "state") == b"STARTED"

    wait_for(started, timeout=15)
    # Like a terminal's Ctrl-C: the whole process group gets SIGINT.
    os.killpg(proc.pid, signal.SIGINT)
    assert proc.wait(timeout=20) == 0
    assert res.get(timeout=5) is None
    assert res.state == "SUCCESS"
    _assert_clean_exit_log(proc)
    assert "warm shutdown" in _log(proc).lower()


def test_sigterm_warm_shutdown_requeues_eta(burmese, redis_client):
    proc = burmese()
    _tasks().add.apply_async((1, 1), countdown=3600)
    wait_for(lambda: redis_client.hlen("unacked") == 1, timeout=15)
    # Group-wide, as systemd (KillMode=control-group) or `tini -g` send it: the
    # children ignore it and the supervisor drives a warm shutdown.
    os.killpg(proc.pid, signal.SIGTERM)
    assert proc.wait(timeout=10) == 0
    assert redis_client.llen("celery") == 1
    assert redis_client.hlen("unacked") == 0
    _assert_clean_exit_log(proc)


def _group_empty(pgid):
    try:
        os.killpg(pgid, 0)
    except ProcessLookupError:
        return True
    except PermissionError:  # only zombies left (macOS)
        return True
    return False


def test_cold_shutdown_stores_worker_lost(burmese, redis_client):
    proc = burmese()
    res = _tasks().sleep_for.delay(5)
    wait_for(
        lambda: redis_client.hget(f"burmese:task:{res.id}", "state") == b"STARTED", timeout=15
    )
    os.killpg(proc.pid, signal.SIGINT)
    wait_for(lambda: "warm shutdown" in _log(proc), timeout=5)
    os.killpg(proc.pid, signal.SIGINT)
    assert proc.wait(timeout=15) != 0
    assert res.state == "FAILURE"
    meta = json.loads(redis_client.get(f"celery-task-meta-{res.id}"))
    assert meta["result"]["exc_type"] == "WorkerLostError", meta
    wait_for(lambda: _group_empty(proc.pid), timeout=5)
    assert "Traceback" not in _log(proc)


def test_second_signal_after_tasks_done_exits_zero(burmese):
    proc = burmese()
    proc.send_signal(signal.SIGTERM)
    wait_for(lambda: "stopping worker processes" in _log(proc), timeout=10)
    # The pool may already be down; either way nothing was running.
    proc.send_signal(signal.SIGTERM)
    assert proc.wait(timeout=15) == 0
    assert "running tasks were killed" not in _log(proc)
    _assert_clean_exit_log(proc)


def test_no_result_backend_runs_without_storing(burmese, redis_client):
    proc = burmese(extra_env={"BURMESE_TEST_RESULT_BACKEND": ""})
    assert "no result_backend configured; task results will not be stored" in _log(proc)
    res = _tasks().add.delay(2, 3)
    wait_for(
        lambda: redis_client.hget(f"burmese:task:{res.id}", "state") == b"SUCCESS", timeout=15
    )
    assert redis_client.keys("celery-task-meta-*") == []


def test_banner_and_ready_shown_at_warning_level(burmese):
    proc = burmese(extra_args=["-l", "warning"])  # the helper waits for " ready."
    log = _log(proc)
    assert "2 × 1" in log
    assert "worker 0 ready" not in log  # info lines are filtered
    registered = int(log.split("tasks:")[1].split()[0])
    # The test app's own tasks all live in sampleapp.tasks (other tests may
    # register more in this process, so count by module).
    from sampleapp import tasks

    user_tasks = {n for n in tasks.add.app.tasks if n.startswith("sampleapp.")}
    assert registered == len(user_tasks)


def test_default_loglevel_is_warning_like_celery(burmese):
    proc = burmese(loglevel=None)  # the helper waits for " ready."
    assert _tasks().log_info.delay("hidden-by-default").get(timeout=15) == "hidden-by-default"
    log = _log(proc)
    assert "2 × 1" in log  # the banner
    assert "hidden-by-default" not in log, log


def test_child_stderr_shown_at_error_level(burmese):
    proc = burmese(extra_args=["-l", "error"])
    assert _tasks().noisy.delay().get(timeout=30) == "quiet"
    wait_for(lambda: "noisy stderr line 9999" in _log(proc), timeout=10)


def _run_cli(extra_env, args=()):
    env = {**os.environ, **extra_env}
    return subprocess.run(
        [sys.executable, "-m", "burmese", "-A", "proj", "worker", *args],
        cwd=APP_DIR,
        env=env,
        capture_output=True,
        text=True,
        timeout=60,
    )


def test_config_error_is_clean(django_app):
    r = _run_cli({"BURMESE_TEST_VISIBILITY_TIMEOUT": "soon"})
    assert r.returncode != 0
    assert r.stderr.startswith("error:"), r.stderr
    assert "Traceback" not in r.stderr, r.stderr


UNREACHABLE = {"BURMESE_TEST_REDIS_URL": "redis://127.0.0.1:1/0"}


def test_unreachable_broker_is_clean(django_app):
    # broker_connection_retry_on_startup=False: fail at once, as Celery does.
    r = _run_cli({**UNREACHABLE, "BURMESE_TEST_RETRY_ON_STARTUP": "0"})
    assert r.returncode != 0
    assert "error: could not connect to the broker" in r.stderr, r.stderr
    assert "Trying again" not in r.stderr, r.stderr
    assert "Traceback" not in r.stderr, r.stderr


def test_unreachable_broker_gives_up_after_max_retries(django_app):
    r = _run_cli({**UNREACHABLE, "BURMESE_TEST_CONNECTION_MAX_RETRIES": "2"})
    assert r.returncode != 0
    assert r.stderr.count("Trying again") == 2, r.stderr
    assert "error: could not connect to the broker" in r.stderr, r.stderr
    assert "Traceback" not in r.stderr, r.stderr


def test_unreachable_broker_retries_until_stopped(django_app, tmp_path):
    log_path = tmp_path / "retry.log"
    proc = subprocess.Popen(
        [sys.executable, "-m", "burmese", "-A", "proj", "worker"],
        cwd=APP_DIR,
        env={**os.environ, **UNREACHABLE},
        stdout=open(log_path, "wb"),
        stderr=subprocess.STDOUT,
        start_new_session=True,
    )
    try:
        wait_for(lambda: "Trying again" in log_path.read_text(errors="replace"), timeout=30)
        proc.send_signal(signal.SIGTERM)
        assert proc.wait(timeout=10) == 0
    finally:
        stop_worker(proc)
    log = log_path.read_text(errors="replace")
    assert "Traceback" not in log, log


def test_check_redis_never_echoes_credentials():
    assert cli._check_redis("brokers", "redis://u:p@h:6379/0") is None
    assert cli._check_redis("brokers", "rediss://h:6380/0") is None
    msg = cli._check_redis("brokers", "amqp://guest:secret@h//")
    assert msg == "Burmese supports only Redis brokers; got amqp://…"
    msg = cli._check_redis("brokers", "guest:secret@h")
    assert msg == "Burmese supports only Redis brokers; got an invalid URL"
    msg = cli._check_redis("result backends", None)
    assert msg is not None and "no result_backend" in msg


def test_hostname_like_celery():
    import socket

    assert cli._expand_hostname("foo") == "celery@foo"
    assert cli._expand_hostname("w1@%h") == f"w1@{socket.gethostname()}"


def test_temporary_log_removed():
    proc = start_burmese_worker()
    path = proc.burmese_tmp_log
    assert os.path.exists(path)
    stop_worker(proc)
    assert not os.path.exists(path)


def _config(argv=(), **conf):
    from burmese import Celery
    from burmese._compat import for_app

    app = Celery("t", set_as_current=False)
    app.conf.update(broker_url="redis://localhost:6379/0", **conf)
    args = cli.build_parser().parse_args(["-A", "t", "worker", *argv])
    return cli.worker_config(args, app.conf, for_app(app).queues(app))


def test_queues_default_to_task_queues():
    from burmese import Queue

    cfg = _config(task_queues=[Queue("celery"), Queue("low"), Queue("celery")])
    assert cfg["queues"] == ["celery", "low"]
    assert _config()["queues"] == ["celery"]
    assert _config(task_default_queue="jobs")["queues"] == ["jobs"]
    assert _config(["-Q", "a,b,a, ,b"])["queues"] == ["a", "b"]


def test_transport_options_passed_or_rejected():
    cfg = _config(
        broker_transport_options={
            "priority_steps": [0, 5],
            "sep": ":",
            "visibility_timeout": 60,
            "retry_on_timeout": True,
            "queue_order_strategy": "round_robin",
        }
    )
    assert cfg["priority_steps"] == [0, 5]
    assert cfg["sep"] == ":"
    for bad in (
        {"global_keyprefix": "app:"},
        {"unacked_key": "mine"},
        {"queue_order_strategy": "priority"},
        {"ack_emulation": False},
    ):
        with pytest.raises(ValueError, match=next(iter(bad))):
            _config(broker_transport_options=bad)


def test_unknown_transport_options_warn(capsys):
    cfg = _config(broker_transport_options={"confirm_publish": True, "made_up_option": 1})
    assert cfg["queues"] == ["celery"]
    err = capsys.readouterr().err
    assert err.startswith("warning:"), err
    assert "confirm_publish, made_up_option" in err, err


def test_unknown_transport_option_starts_with_warning(burmese):
    proc = burmese(extra_env={"BURMESE_TEST_TRANSPORT_OPTIONS": '{"confirm_publish": true}'})
    assert _tasks().add.delay(1, 2).get(timeout=15) == 3
    assert "warning: broker_transport_options confirm_publish" in _log(proc)


def test_global_keyprefix_fails_at_startup(django_app):
    r = _run_cli({"BURMESE_TEST_TRANSPORT_OPTIONS": '{"global_keyprefix": "app:"}'})
    assert r.returncode != 0
    assert r.stderr.startswith("error:"), r.stderr
    assert "global_keyprefix" in r.stderr, r.stderr
    assert "Traceback" not in r.stderr, r.stderr


def test_supervisor_module_imports_no_app_code():
    code = (
        "import sys, burmese._supervise; "
        "print(sorted({m.split('.')[0] for m in sys.modules} & {'celery', 'kombu', 'django'}))"
    )
    r = subprocess.run([sys.executable, "-c", code], capture_output=True, text=True, timeout=60)
    assert r.returncode == 0, r.stderr
    assert r.stdout.strip() == "[]"


def test_supervisor_imports_only_native():
    # The supervisor stays small: importing burmese._native loads no other
    # burmese module (the package's API is loaded on first use).
    code = (
        "import sys, burmese._supervise; "
        "print(sorted(m for m in sys.modules if m.split('.')[0] == 'burmese'))"
    )
    r = subprocess.run([sys.executable, "-c", code], capture_output=True, text=True, timeout=60)
    assert r.returncode == 0, r.stderr
    assert r.stdout.strip() == str(["burmese", "burmese._native", "burmese._supervise"])


def test_package_api_loads_on_first_use():
    import burmese

    assert burmese.Celery.__module__ == "burmese.app"
    assert {"Celery", "Queue", "Task", "current_app", "shared_task", "__version__"} <= set(dir(burmese))
    with pytest.raises(AttributeError):
        burmese.nope  # noqa: B018


def test_launcher_execs_into_slim_supervisor(burmese):
    proc = burmese()
    sup = psutil.Process(proc.pid)  # same PID: exec, not a child
    cmdline = sup.cmdline()
    assert "burmese._supervise" in cmdline, cmdline
    # The config (with the broker URL, which may hold credentials) isn't on argv.
    assert not any("redis://" in a for a in cmdline), cmdline
    assert _tasks().add.delay(1, 2).get(timeout=15) == 3


@pytest.mark.skipif(sys.platform != "linux", reason="cgroup memory limits are Linux-only")
def test_derived_memory_limit_below_baseline_does_not_churn(burmese, tmp_path):
    # A cgroup whose memory.max leaves each process less than the app itself:
    # the derived limit would re-fork every worker after every task.
    root = tmp_path / "cgroup"
    root.mkdir()
    (root / "memory.max").write_text(f"{64 * 2**20}\n")
    proc = burmese(
        concurrency=None,
        extra_args=["--processes", "2", "--threads", "1"],
        extra_env={"BURMESE_CGROUP_ROOT": str(root)},
    )
    t = _tasks()
    for i in range(6):
        assert t.add.delay(i, i).get(timeout=15) == 2 * i
    log = _log(proc)
    assert "memory limit: off" in log, log
    assert "draining worker" not in log, log
    assert len(re.findall(r"worker \d+ ready \(pid", log)) == 2, log  # never re-forked


def test_task_logger_info_shown_at_info_level(burmese):
    # The fixture runs `-l info`, like `celery worker -l info` (which prints it).
    proc = burmese()
    assert _tasks().log_info.delay("hello-from-task").get(timeout=15) == "hello-from-task"
    line = "sampleapp.tasks.log_info["
    wait_for(lambda: "task says hello-from-task" in _log(proc), timeout=10)
    shown = [ln for ln in _log(proc).splitlines() if "task says hello-from-task" in ln]
    assert line in shown[0] and "INFO" in shown[0], shown


def test_app_configured_task_logger_logs_each_line_once(burmese):
    proc = burmese(extra_env={"BURMESE_TEST_TASK_LOGGING": "1"})
    assert _tasks().log_info.delay("once-only").get(timeout=15) == "once-only"
    wait_for(lambda: "task says once-only" in _log(proc), timeout=5)
    stop_worker(proc)
    log = _log(proc)
    assert log.count("task says once-only") == 1, log
    assert "app-task-log: task says once-only" in log, log


def test_task_logger_info_hidden_at_warning_level(burmese):
    proc = burmese(extra_args=["-l", "warning"])
    assert _tasks().log_info.delay("quiet-please").get(timeout=15) == "quiet-please"
    # Its result is stored after the output is written: nothing more will come.
    assert "quiet-please" not in _log(proc)


@needs_celery
def test_billiard_after_fork_hooks_run_in_workers(burmese, celery_peer_app):
    from celery_peer import tasks  # a Celery app's billiard hooks, under `burmese -A celery_peer`

    burmese(app=CELERY_APP)
    assert tasks.after_fork_ran.delay().get(timeout=15) is True


def test_consumes_task_queues_without_q(burmese):
    burmese(extra_env={"BURMESE_TEST_TASK_QUEUES": "celery,routed"})
    res = _tasks().add.apply_async((4, 5), queue="routed")
    assert res.get(timeout=15) == 9


@needs_celery
def test_task_options_now_supported_signals_still_named():
    from celery import Celery, signals

    app = Celery("t", set_as_current=False)
    app.conf.task_soft_time_limit = 30
    app.conf.worker_prefetch_multiplier = 1
    app.conf.worker_disable_prefetch = True

    @app.task(name="a.late", acks_late=True, rate_limit="10/m", time_limit=5, shared=False)
    def late():
        pass

    def receiver(**kw):
        pass

    signals.task_failure.connect(receiver)
    try:
        found = cli._unsupported_settings(app)
    finally:
        signals.task_failure.disconnect(receiver)
    assert [f for f in found if "signals" not in f] == [], found
    assert any("task_failure" in f for f in found), found


@needs_celery
def test_retry_on_worker_lost_warned():
    from celery import Celery, Task

    if not hasattr(Task, "retry_on_worker_lost"):
        pytest.skip("retry_on_worker_lost is Celery 5.5+")

    app = Celery("t", set_as_current=False)

    @app.task(name="a.lost", retry_on_worker_lost=True, shared=False)
    def lost():
        pass

    assert "retry_on_worker_lost (tasks: a.lost)" in cli._unsupported_settings(app)


@needs_celery
def test_unsupported_worker_settings_warned():
    from celery import Celery

    from celery.app.defaults import NAMESPACES

    if "soft_shutdown_timeout" not in NAMESPACES["worker"]:
        pytest.skip("Celery 5.5+ settings")
    app = Celery("t", set_as_current=False)
    app.conf.worker_soft_shutdown_timeout = 5
    app.conf.worker_eta_task_limit = 100
    found = cli._unsupported_settings(app)
    assert "worker_soft_shutdown_timeout = 5" in found, found
    assert "worker_eta_task_limit = 100" in found, found


def test_redis_timeouts_mapped_from_celery_config():
    cfg = _config(
        broker_transport_options={"socket_timeout": 7, "socket_connect_timeout": 3},
        redis_socket_timeout=30,
        redis_socket_connect_timeout=4,
    )
    assert cfg["socket_timeout"] == 7.0
    assert cfg["socket_connect_timeout"] == 3.0
    assert cfg["result_socket_timeout"] == 30.0
    assert cfg["result_socket_connect_timeout"] == 4.0
    # Unset broker timeouts fall back to Burmese's defaults in the supervisor.
    cfg = _config()
    assert cfg["socket_timeout"] is None and cfg["socket_connect_timeout"] is None
    assert cfg["result_socket_timeout"] == 120.0  # Celery's default


def _burmese_project(tmp_path, monkeypatch):
    pkg = tmp_path / "bproj"
    pkg.mkdir()
    (pkg / "__init__.py").write_text("from .celery import app\n")
    (pkg / "celery.py").write_text(
        "from burmese import Celery, Queue\n"
        "app = Celery('bproj', broker='redis://localhost:6379/0', set_as_current=False)\n"
        "app.conf.task_queues = [Queue('a'), 'b', Queue('a')]\n"
    )
    monkeypatch.syspath_prepend(str(tmp_path))
    for mod in ("bproj", "bproj.celery"):
        sys.modules.pop(mod, None)


def test_find_app_burmese_forms(tmp_path, monkeypatch):
    import burmese
    from burmese._app import find_app

    _burmese_project(tmp_path, monkeypatch)
    apps = {spec: find_app(spec) for spec in ("bproj", "bproj.celery", "bproj.celery:app")}
    assert all(isinstance(a, burmese.Celery) for a in apps.values())
    assert len({id(a) for a in apps.values()}) == 1


def test_worker_config_burmese_app_queues(tmp_path, monkeypatch):
    from burmese._app import find_app
    from burmese._compat import for_app

    _burmese_project(tmp_path, monkeypatch)
    app = find_app("bproj")
    args = cli.build_parser().parse_args(["-A", "bproj", "worker"])
    cfg = cli.worker_config(args, app.conf, for_app(app).queues(app))
    assert cfg["queues"] == ["a", "b"]
    assert for_app(app).signals_hooked(app) == []
