# Burmese

Burmese is a Rust replacement for [Celery](https://docs.celeryq.dev/). Change
`from celery import ...` to `from burmese import ...`, start
`burmese -A proj worker` where you ran `celery -A proj worker`, and uninstall
Celery. Your tasks, your `.delay()` calls and your `AsyncResult(...).get()`
keep working. An unchanged Celery app works too: Burmese's worker runs it as is.

Why use it:

- **Less memory per task slot.** Celery's prefork pool runs one process per
  concurrent task. Burmese runs *M processes × N threads*. They are forked from
  one preloaded, `gc.freeze()`d copy of your app, and a process that grows too
  large is recycled gracefully. Memory-limited containers stop getting
  OOM-killed.
- **Wire-compatible with Celery.** Burmese reads and writes Celery's message
  protocol (v2, JSON) and result format on Redis. Celery workers and Burmese
  workers can share the same queues.
- **A built-in dashboard** in the Django admin: tasks, queues and workers, plus
  retry and delete for failed tasks.

Redis is the only broker and the only result backend.

> **Status: early.** The worker and the `burmese` Python package are usable,
> with Celery installed or not. Workflows (chains, groups, chords) and a
> built-in scheduler are planned. See [What isn't supported yet](#what-isnt-supported-yet).

## Requirements

- Linux or macOS (no Windows)
- Python 3.10+
- Celery is not required. To keep running a Celery app, or to mix Celery
  processes in, Celery 5.3+ (tested with 5.3.6 and 5.7)
- Redis 6.0+ as both broker and result backend (`redis://` or `rediss://`)
- A Rust toolchain to build from source (Burmese isn't on PyPI yet)
- Django 5.0+, only if you want the dashboard

## Installation

Install Burmese into your app's virtualenv:

```sh
pip install /path/to/burmese              # builds the Rust extension with maturin
pip install "/path/to/burmese[django]"    # also pulls in Django, for the dashboard
```

This installs the `burmese` command.

## Quick start

An app looks exactly like a Celery app, importing from `burmese`:

```python
# proj/celery.py
from burmese import Celery

app = Celery("proj", broker="redis://localhost:6379/0", backend="redis://localhost:6379/0")

@app.task
def add(x, y):
    return x + y
```

Run Burmese in place of `celery worker`:

```sh
burmese -A proj worker -l info
```

Send tasks as with Celery. Burmese publishes them, runs them and stores the results:

```python
>>> from proj.celery import add
>>> add.delay(2, 3).get(timeout=10)
5
```

`-A` takes the same values as `celery -A`: a module (`proj`) or `module:attribute` (`proj.celery:app`).

### In a Django project

Use Celery's standard Django setup, importing from `burmese`:

```python
# proj/celery.py
import os
from burmese import Celery

os.environ.setdefault("DJANGO_SETTINGS_MODULE", "proj.settings")

app = Celery("proj")
app.config_from_object("django.conf:settings", namespace="CELERY")
app.autodiscover_tasks()
```

```python
# proj/__init__.py
from .celery import app as celery_app

__all__ = ("celery_app",)
```

```python
# proj/settings.py
CELERY_BROKER_URL = "redis://localhost:6379/0"
CELERY_RESULT_BACKEND = "redis://localhost:6379/0"
```

Then run from the project directory:

```sh
burmese -A proj worker -l info
```

## Moving from Celery

Change the imports; the names, arguments and defaults are Celery's:

| Celery | Burmese |
| --- | --- |
| `from celery import Celery, Task, shared_task, current_app` | `from burmese import Celery, Task, shared_task, current_app` |
| `from kombu import Queue` | `from burmese import Queue` |
| `from celery.exceptions import Retry, Reject, Ignore, ...` | `from burmese.exceptions import Retry, Reject, Ignore, ...` |
| `from celery.result import AsyncResult` | `from burmese.result import AsyncResult` |
| `from celery import states` | `from burmese import states` |
| `from celery.utils.log import get_task_logger` | `from burmese.utils.log import get_task_logger` |

Then replace `celery -A proj worker` with `burmese -A proj worker` and remove
Celery from your requirements. Configuration stays where it is: `app.conf`,
`config_from_object(..., namespace="CELERY")`, Django `CELERY_*` settings,
with Celery's lowercase names and defaults (`BROKER_URL`-style uppercase
names aren't read).

You can also move in two steps: keep your Celery app and run only the worker
under Burmese (`burmese -A proj worker` accepts either kind of app), then
switch the imports.

Results written by Burmese and by Celery are interchangeable. An exception
from `.get()` is rebuilt the way Celery does it: the original class when its
module is already imported, else a class of the same name. Celery's own
exceptions come back as `burmese.exceptions` classes.

## Running the worker

```text
burmese -A APP worker [-Q QUEUES] [-c N] [--processes M] [--threads N]
                      [--start-method fork|spawn] [-n NAME] [-l LEVEL]
```

| Flag | Meaning |
| --- | --- |
| `-Q`, `--queues` | Comma-separated queues. Default: every queue in `task_queues`, else `task_default_queue` (`celery`). |
| `-c`, `--concurrency` | Total tasks running at once on this worker, as in Celery. Default: `worker_concurrency`, else processes × threads. |
| `--processes` | Worker processes. Default: the container's CPU limit (cgroup v2), else the CPU count. |
| `--threads` | Threads per process. Default: `ceil(concurrency / processes)`, else 8. |
| `--start-method` | `fork` (default) forks workers from the preloaded app. `spawn` starts each fresh, for code that isn't fork-safe. |
| `-n`, `--hostname` | Node name, e.g. `worker1@%h`. Default: `burmese@<host>`. Give every worker on a host its own name. |
| `-l`, `--loglevel` | `DEBUG`, `INFO`, `WARNING` (default, as Celery) or `ERROR`. |

### Choosing processes and threads

Burmese suits I/O-bound tasks (HTTP calls, email, database work): one process
runs many of them at once. Some sensible settings:

- **Mostly I/O-bound** (the usual case): keep the defaults, or set `-c` and let
  Burmese split it, e.g. `-c 32` on a 4-CPU container gives 4 processes × 8 threads.
- **CPU-heavy tasks:** run a separate worker for their queue with
  `--threads 1`. Each task then gets its own process, as with Celery's prefork pool.
- **Tasks that aren't thread-safe:** also `--threads 1`.

### Memory limits

After each task, a worker process whose peak memory is over the limit
finishes its running tasks, exits, and is replaced by a fresh fork. The limit
is `worker_max_memory_per_child` (KiB) if you set it. Otherwise, inside a
cgroup v2 memory limit, it is about 80% of the container's memory divided
across the processes. `worker_max_tasks_per_child` recycles the same way.

### Stopping

The first SIGTERM or SIGINT is a warm shutdown: Burmese stops taking messages,
gives back tasks waiting for their ETA, and waits for running tasks. A second
signal, or SIGQUIT, is a cold shutdown: running tasks are killed. An
`acks_late` task's message goes back on the queue to run again; any other
task fails with `WorkerLostError`. In a container, run under an init (`docker run --init`,
`tini`).

## Writing tasks

Write tasks with Celery's API, imported from `burmese`. The worker finds them
in your app's task registry, the same way `celery worker` does.

```python
from burmese import shared_task
from burmese.utils.log import get_task_logger

logger = get_task_logger(__name__)


@shared_task
def add(x, y):
    return x + y


@shared_task(bind=True, max_retries=3)
def fetch(self, url):
    try:
        return http_get(url)
    except TimeoutError as exc:
        # Republished with the same task id; runs again in 30 s.
        raise self.retry(exc=exc, countdown=30)


@shared_task
def send_welcome(user_id):
    logger.info("sending welcome email to %s", user_id)
    ...
```

### What works

- `@app.task`, `@shared_task`, `bind=True`, `name=`, and custom `base=` Task
  classes. The hooks `before_start`, `on_success`, `on_failure`, `on_retry`
  and `after_return` run as under Celery.
- Calling a task: `.delay()`, `.apply_async()` with `countdown`, `eta`,
  `expires`, `queue`, `priority` and `task_id`, and `send_task()`. Messages
  are built and published in Rust, in Celery's format. Arguments are checked
  against the task's function first, as Celery does (`TypeError`; turn it off
  with `@app.task(typing=False)` or `Celery(strict_typing=False)`).
- Routing: `task_routes` as a dict, a list of dicts, glob and `re.compile()`
  patterns, or router functions; `task_queues` and `task_default_queue`.
- Results: `AsyncResult.get(timeout=, propagate=)`, `.ready()`,
  `.successful()`, `.failed()`, `.state`, `.result`, `.traceback`,
  `.forget()`. A successful task stores `SUCCESS` and its return value; an
  exception stores `FAILURE` with its traceback. `.get()` waits on the result
  channel, as Celery's Redis backend does, and raises Celery's error when
  called inside a task.
- Retries: `self.retry()` with `countdown`, `eta`, `exc`, `max_retries` and
  `throw`, and `autoretry_for` with `retry_kwargs`, `retry_backoff`,
  `retry_backoff_max` and `retry_jitter`. The task shows as `RETRY` until it
  runs again.
- Progress: `self.update_state(state="PROGRESS", meta={...})`, read back with
  `.state` and `.info`.
- Eager mode: `task_always_eager`, `task_eager_propagates`, `.apply()` and
  calling a task directly (`add(2, 3)`).
- `expires`: an expired task isn't run and is stored as `REVOKED`.
- Task options, as Celery documents them: `acks_late`,
  `reject_on_worker_lost`, `acks_on_failure_or_timeout`, `ignore_result`,
  `store_errors_even_if_ignored`, `track_started` and `rate_limit`. Raising
  `Reject` or `Ignore` in a task works as under Celery.
- Time limits: `time_limit` kills the task's worker process and fails the task
  with `TimeLimitExceeded`. Other tasks running in that process fail with
  `WorkerLostError`. `soft_time_limit` raises `SoftTimeLimitExceeded` in the
  task. With `--threads 1` it also interrupts `sleep` and waits on sockets.
  With more threads, it only arrives once the task is running Python code again.
- Priorities, with Celery's Redis priority steps.
- `self.request` (id, retries, args and so on) and `current_task`.
- Task logging with `get_task_logger`, formatted as Celery does.
- Django: database connections are closed before and after each task
  (`close_old_connections()`), as Celery does.

### Rules for tasks under Burmese

- **Assume thread-safety.** Several tasks run at once as threads of one
  process. Module-level state they change (caches, counters, client objects)
  must be thread-safe, or use thread-local storage. Most HTTP, database and
  email clients are already fine. If a task can't be made safe, run its queue
  with `--threads 1`.
- **Don't start threads or open connections at import time.** Your app is
  imported once and then forked. Open clients lazily, inside tasks or on first use.
- **Arguments and return values must be JSON.** Burmese accepts only Celery's
  JSON serializer. Messages using pickle, msgpack or compression are acked and
  dropped, as Celery does with a message it can't decode.
- **Keep ETAs shorter than `visibility_timeout`** (default 1 hour), as with
  Celery on Redis. A message held longer can be delivered twice. The same goes
  for `acks_late` tasks that run longer, and for messages waiting on a
  `rate_limit`.

## The dashboard (Django admin)

```python
# settings.py
INSTALLED_APPS = [
    ...
    "burmese.contrib.django",
]
```

Run `python manage.py migrate`. It creates no tables, only two permissions.
The admin then shows **Burmese → Tasks**:

![The Burmese task dashboard in the Django admin](docs/images/dashboard-tasks.png)

- **Tasks**: queued, scheduled, running, succeeded, failed, retried and
  revoked, each with its arguments, result or traceback, worker, and times.
  "Live poll" reloads every 3 s.
- **Queues**: how many messages wait in each queue, and how many workers
  consume it.
- **Workers**: live Burmese workers, with pid, processes × threads, queues
  and last heartbeat. Running tasks whose worker died are marked "(worker gone)".
- **Retry** and **Delete** for failed tasks. Retry sends the original message
  again, with the same task id. Delete removes the dashboard's record only;
  the Celery result stays.

Superusers see everything. Other staff need `burmese.view_task` to look and
`burmese.change_task` to retry or delete. The dashboard uses the current app
(Burmese's, else Celery's). Set `BURMESE_CELERY_APP = "proj.celery:app"` to
choose another.

Tasks run by real Celery workers show in reduced form: final state, result or
error, labelled "run by a Celery worker". Celery workers aren't listed on the
Workers page.

## Running alongside Celery

Burmese and Celery processes can share the same Redis and queues:

- Celery clients send tasks that Burmese workers run, and Burmese clients send
  tasks that Celery workers run (retries included).
- Celery workers and Burmese workers consume the same queue without losing or
  duplicating messages, and messages from a crashed worker of either kind are
  restored.
- Results are stored in Celery's format, so `AsyncResult` works whichever
  worker ran the task.

This lets you move one queue at a time. Route pickle or compressed messages
to queues that only Celery consumes.

## What isn't supported yet

Burmese logs a startup warning when your app uses something it doesn't
handle. Planned, roughly in order:

- **Workflows:** signatures (`.s()`, `.si()`), `chain`, `group`, `chord`,
  `link` / `link_error`. The `burmese` package doesn't have them yet. A task
  sent by Celery carrying a workflow still runs, but the workflow isn't
  followed, with a warning in the log.
- **Periodic tasks:** a built-in scheduler that reads `beat_schedule`, with
  schedules editable from the admin. Until then, keep running `celery beat`.
- **Operations:** `celery inspect` / `celery control` (including revoke),
  task events for Flower, `revoke`, and Celery signals (`task_prerun`,
  `task_failure`, ...).

Burmese never prefetches: it takes a message only when it has a free slot. It
accepts `worker_prefetch_multiplier` and ignores it.

Also not supported: `retry_on_worker_lost`, `worker_soft_shutdown_timeout`,
`worker_eta_task_limit`, brokers or result backends other than Redis, Redis
Sentinel and Unix sockets, `global_keyprefix`, serializers other than JSON,
Celery's uppercase setting names, router classes named by dotted strings in
`task_routes`, and Windows.

See [`docs/operations.md`](docs/operations.md) for which `app.conf` settings
are honored, timeouts, delivery details and production notes.

## Development

```sh
make up          # start Redis for tests (Docker)
make dev         # create .venv with uv, install deps, build the extension
make test        # Rust and Python test suites
make test-no-celery  # the Python suite in a venv without Celery
make lint        # cargo fmt --check and clippy
```

The repository is a Cargo workspace plus a maturin-built Python package:

| Path | What it is |
| --- | --- |
| `crates/burmese-core` | Message protocol, task states, and the broker / result / store traits |
| `crates/burmese-redis` | The Redis implementations (the only crate that talks to Redis) |
| `crates/burmese-worker` | Supervisor, consumer, and the process × thread pool |
| `crates/burmese-py` | PyO3 extension (`burmese._native`) |
| `python/burmese` | The Celery-compatible package, CLI, task runner and the Django dashboard |
| `testapps/django_app` | Sample Django project used by the tests: `proj` on `burmese`, `celery_peer` its real-Celery twin |

Try the sample app's worker with
`cd testapps/django_app && ../../.venv/bin/burmese -A proj worker -l info`.
The roadmap is in
[`docs/superpowers/specs/2026-12-09-burmese-roadmap-design.md`](docs/superpowers/specs/2026-12-09-burmese-roadmap-design.md).
