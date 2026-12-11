# Burmese roadmap: feature order and iterations

Date: 2026-12-09
Status: approved; iterations 0–5 done (see Progress)

## Intent

Burmese is a Rust replacement for Celery, Redis-only, that Python users adopt without rewriting their code. This document puts Celery's feature surface into an ordered set of iterations. Each iteration ends with something that runs and can be checked, and each builds on the Rust core rather than on Celery internals.

**The first useful moment:** an existing, unmodified Celery app keeps calling `.delay()`. A Burmese worker, started in place of `celery worker`, consumes and runs those tasks. The app's `AsyncResult(...).get()` returns the right values. A basic Django-admin page shows each task being queued, running, and finishing as succeeded, failed or requeued.

## Progress

Update this table, and the status line under each iteration, when an iteration is finished.

| Iteration | Status | Landed in |
| --- | --- | --- |
| 0. Foundations | Done | before `870701b` |
| 1. Worker MVP | Done | before `870701b` |
| 2. Dashboard v1 | Done | `870701b` |
| 3. Dashboard v2 | Done | `d2cfa50` |
| 4. Task options and reliability | Done | `4bfe145` |
| 5. Python package as a drop-in | Done | `b839d91` |
| 6. Workflows (canvas) | Next | |
| 7. Built-in scheduler | Not started | |
| 8. Celery operational compatibility | Not started | |

## Goals

- Interoperate with real Celery on the same Redis, both ways: Celery clients → Burmese worker now, and Burmese clients ↔ Celery workers once the Python package lands.
- Rust does the work: consuming, acknowledging, task state, result storage and scheduling live in Rust crates behind abstractions.
- Ship a Python package that eventually replaces `celery` imports (`Celery`, `@app.task`, `@shared_task`, `.delay()`, `.apply_async()`, `AsyncResult`, Django settings loading).
- A built-in dashboard as a Django admin module, inspired by Sidekiq's Web UI.
- A built-in scheduler (Celery beat equivalent) with schedules editable at runtime from the admin.

## Non-goals

- Brokers other than Redis (no AMQP, SQS, etc.).
- Result backends other than Redis (no SQLAlchemy, Mongo, S3, etc.).
- A dashboard for non-Django apps (Flask, FastAPI, scripts), for now.
- A separate scheduler process or package (no `beat` daemon, no django-celery-beat equivalent).

## Anti-goals (failure even if it "works")

- Wire-incompatible with Celery: a Celery client or worker on the same Redis can't read what Burmese writes, or the reverse.
- Redis types or key layouts leaking outside `burmese-redis`.
- The dashboard or the Python package querying Redis directly.
- Scheduled jobs firing twice when several workers run.

## Constraints

- **Target Celery/kombu 5.7.x** wire behavior (latest release). Message protocol v2, JSON serializer. Key facts from the research:
  - Producers `LPUSH` a JSON envelope onto a list named after the queue (default `celery`). Consumers `BRPOP` from it.
  - Priority on Redis uses sub-lists `<queue>\x06\x16<step>` with steps `[0,3,6,9]`; 0 is the highest priority.
  - The envelope has `body` (base64), `headers` (`id`, `task`, `eta`, `expires`, `retries`, `timelimit` = `[hard, soft]`, `root_id`, `parent_id`, `group`, …) and `properties` (`delivery_tag`, `correlation_id`, `reply_to`, `delivery_info`, `priority`). The body is `[args, kwargs, embed]`.
  - Ack emulation uses kombu's global keys: `unacked` hash, `unacked_index` sorted set, `unacked_mutex` lock. `visibility_timeout` defaults to 3600s. Restored messages are pushed back with `RPUSH`.
  - Results are written with `SETEX celery-task-meta-<id>` and `PUBLISH` on the same channel name. Clients wait by subscribing, so a missing `PUBLISH` makes `.get()` hang.
  - Result fields: `status`, `result`, `traceback`, `children`, `date_done`, `task_id`. JSON exceptions are `{exc_type, exc_message, exc_module}`.
  - `self.retry()` republishes a new message with the **same task id** and a `countdown`/`eta` (default 180s), then raises `Retry`.
- **kombu `main` (unreleased) changes the consume path** to an atomic Lua pop plus "wake" lists. The Redis broker must be built so it can support either path.
- **Memory per unit of concurrency is a core goal.** Celery's one-process-per-slot prefork model OOMs memory-limited containers and caps scale-out. Burmese runs tasks as *M processes × N threads* forked from a preloaded parent (see Execution model). Research: `docs/research/2026-12-09-execution-model-memory.md`.
- **Django 5.0+ (so Python 3.10+)** for the test app and the admin module. Also test against the latest Django.
- **Installed Celery 5.3+** must work for iterations 1–4, while the worker imports the app's own Celery. CI tests against 5.3 and 5.7. Rely only on Celery internals that are stable across that range. The wire target stays 5.7.x; version-specific wire features (e.g., 5.7's chord `.d`/`.c` keys) are handled per version in iteration 6.
- **Platforms: Linux and macOS only.** No Windows support. Unix process and signal semantics may be assumed. Builds are local for now; PyPI publishing is in the backlog.
- **Build tooling:** a Cargo workspace (edition 2024) and maturin for the PyO3 wheel.

## Approaches considered

**A. Burmese runs the loop, Celery's tracer runs the tasks.** Rust consumes, acks and runs tasks in parallel, then calls `celery.app.trace` to execute each one, which gives result storage, retry, chains and signals for free. Fastest to a first demo with exact Celery behavior. But results and retries happen in Celery's Python code, so the Redis result-store abstraction is never exercised. Every later iteration means removing Celery from the middle of execution.

**B. Burmese does the work in Rust from the start; Celery is used only to find task functions. (Chosen.)** Rust parses and validates messages, calls the task function, and records outcomes itself: `celery-task-meta-*` plus `PUBLISH`, and dashboard state. `self.retry()` still works: Celery republishes through its own client code, and Burmese catches `Retry` and records `RETRY`. More work up front, and chains and signals come later. In return, the core (protocol, result store, states) is real Rust from iteration 1, and the Python package and dashboard build directly on it.

**C. Python package first.** Dropped: it delays the first goal, a worker serving an existing Celery app.

The user chose **B**, because the point of Burmese is that Rust does the work, and A would leave the abstractions theoretical until late.

## Decisions made with the user

- Redis is the only broker and the only result backend, each behind its own abstraction.
- First win: a Burmese worker consuming from an existing, unmodified Celery app, plus a basic task view.
- Dashboard is a Django admin module (`burmese.contrib.django`). Django-only is acceptable for now.
- The Python package and a Django 5+ test app are part of the project.
- Approach B (above).
- Scheduler is built in (no separate package), editable at runtime from the admin, and comes late in the roadmap.
- Schedule ownership: `beat_schedule` seeds the store once. After that the admin owns every entry. On later starts, entries newly added to config are added, but admin edits and deletes are never undone by a deploy.
- Mixed fleets: the dashboard shows tasks run by real Celery workers in reduced form (final state, result, error, read from `celery-task-meta-*` through `ResultBackend`) and labels them as run by a Celery worker.
- Celery 5.3+ supported while the worker imports the app's Celery; Linux and macOS only.
- Execution model: M processes × N threads, forked from a preloaded "zygote", with graceful memory-based recycling (below). The user's tasks are mostly I/O-bound (HTTP, email, DB), with very few heavy-computation tasks.

## Execution model

- **What Rust owns** (the supervisor, inside the `burmese` launcher process): Redis consume and ack, ETA timers, results, dashboard records, dispatch, and supervision, all outside the GIL. Python runs only task code, behind a narrow "run this job / here is the outcome" interface. This follows Temporal's sdk-core split.
- **The zygote.** The supervisor starts one single-threaded Python *zygote* process. It imports the user's app (Django included), closes DB connections, runs `gc.collect(); gc.freeze()`, and then only forks worker processes on request.
  - Nothing that starts threads, or opens sockets that would be shared, may run in the zygote.
  - The tokio supervisor itself never forks.
- **Worker processes** run a pool of N Python threads each and take up to N jobs at a time from the supervisor. Django's `close_old_connections()` runs around every job.
- **Sizing:**
  - `-c/--concurrency` keeps Celery's meaning: total concurrent tasks per worker node.
  - New `--processes M` defaults to the container's CPU limit (cgroup v2 `cpu.max`, else the CPU count).
  - New `--threads N` defaults to `ceil(c / M)`. With no `-c`, N defaults to 8, so c = M × 8.
  - `--threads 1` gives Celery-prefork-like behavior: one task per process, killable, no thread-safety concerns. This is the recommended setting for a separate worker serving a queue of heavy CPU tasks.
- **Memory guard:**
  - Each worker process's RSS is sampled. A worker over its limit is *drained*: it gets no new jobs, finishes the ones in flight, exits, and the zygote forks a replacement.
  - The limit is `worker_max_memory_per_child` (Celery key, KiB) if set. Otherwise, when cgroup v2 `memory.max` is set, it is `(0.8 × memory.max − supervisor RSS) / M`. Workers' peak RSS already includes the zygote pages they share, so the zygote isn't subtracted separately.
  - `worker_max_tasks_per_child` drains the same way.
- **Killing:** a Python thread can't be killed. A soft time limit raises `SoftTimeLimitExceeded` in the task thread (async exception, delivered between bytecodes). A hard limit, or `revoke(terminate=True)`, kills the whole worker process. Its other in-flight tasks then fail with `WorkerLostError`, or are redelivered under `acks_late`. This is documented, and `--threads 1` avoids it.
- **Fallback:** `--start-method spawn` starts workers fresh instead of forking. It's for fork-unsafe environments; macOS system frameworks can make fork unsafe.
- **Future executors behind the same seam:** an asyncio executor for `async def` tasks, and free-threaded CPython once psycopg/Django support it. Subinterpreters are ruled out: PyO3 modules can't load in them.

## Repository layout (Claude's proposal; the user accepted the direction)

```
burmese/
├── Cargo.toml               # workspace
├── pyproject.toml           # maturin: builds the `burmese` wheel
├── crates/
│   ├── burmese-core/        # task model, Celery message types (v2), states,
│   │                        # Broker / ResultBackend / TaskStateStore traits
│   ├── burmese-redis/       # the only crate that depends on Redis
│   ├── burmese-worker/      # supervisor, child-process pool, consume→run→record loop
│   └── burmese-py/          # PyO3 bindings (cdylib) compiled into the wheel
├── python/burmese/
│   ├── __init__.py, cli.py  # `burmese -A proj worker` console entry point
│   └── contrib/django/      # admin module: apps.py, admin.py, urls, templates/
├── testapps/django_app/     # Django 5 project, starts on real Celery
├── compose.yml, Makefile
```

- `crates/app` is removed.
- The worker starts through the Python package's console script, so it runs inside the user's virtualenv with their code importable. The script calls into Rust.

## Iterations

Each iteration lists its scope and **done when**. Out-of-scope items are pushed to a named later iteration.

### Iteration 0: Foundations

**Status: done.**

- Restructure the repo into the layout above. Set up maturin, so `pip install -e .` / `maturin develop` builds and imports `burmese`.
- `testapps/django_app`: a Django 5 project wired with **real Celery** the standard way (`proj/celery.py`, `CELERY_`-prefixed settings, `autodiscover_tasks`, `@shared_task`), with a handful of sample tasks: success, raises an exception, calls `self.retry()`, sleeps.
- Test harness: Rust unit tests; a Python integration suite (pytest) that runs against the compose Redis; Makefile targets for both.
- Fixture capture: record real Celery 5.7 messages and result payloads from the test app into checked-in fixtures, used as golden tests for parsing and writing.
- **Done when:** `make up && make test` passes on a clean checkout, and the test app runs end to end with a real `celery worker`.

### Iteration 1: Worker MVP (interop with an existing Celery app)

**Status: done.**

- `burmese-core`:
  - Protocol v2 envelope and body types; JSON serializer with kombu's special-type encoding (`__type__` datetime, etc.).
  - Task states.
  - `Broker`, `ResultBackend` and `TaskStateStore` (dashboard records) traits.
- `burmese-redis`:
  - `BRPOP` across the configured queues and their priority sub-lists.
  - kombu-compatible `unacked` / `unacked_index` bookkeeping, ack, and the visibility-timeout restore sweep using `unacked_mutex`. Must coexist with real Celery workers on the same keys.
  - Results via `SETEX` + `PUBLISH`, never overwriting a stored `SUCCESS`.
- `burmese-worker`:
  - Supervisor, zygote, and M worker processes × N threads, sized as in Execution model (`-c`, `--processes`, `--threads`).
  - Memory guard and `worker_max_tasks_per_child` draining and re-forking, plus replacement of crashed workers. Memory is the user's core pain, so this ships in iteration 1.
  - Each child imports the user's Celery app (`-A proj`, Django settings honored), looks up the task in `app.tasks`, and calls it. Bound tasks get a correct enough `self.request` for `self.retry()` to work.
  - Outcomes: return value → `SUCCESS`; exception → `FAILURE` with traceback; `Retry` → `RETRY`.
  - **Task class hooks fire as under Celery** *(Claude's call)*: `before_start`, `on_success`, `on_failure`, `on_retry`, `after_return`. Apps commonly put alerting and cleanup in a custom `base=` class, and losing those silently would break the "unmodified app" promise in a way tests miss. `current_task` / the request context is set for the duration of the call.
  - Messages whose `embed` carries `callbacks`, `errbacks`, `chain` or `chord` before iteration 6: the task still runs, and a loud warning is logged that the workflow part was not followed. Recording `children` also waits for iteration 6.
  - Ack follows Celery's default (early ack when execution starts).
  - **ETA/countdown support is required here,** because retries arrive as countdown messages. Held messages stay in `unacked`, matching kombu.
  - `expires` is honored (`REVOKED`).
  - Warm shutdown requeues held messages.
- Dashboard records: on received / started / succeeded / failed / retried, the worker writes per-task lifecycle records through `TaskStateStore` (Burmese-owned keys, own namespace, with retention).
- CLI: `burmese -A proj worker` with `-Q`, `-c`, `--processes`, `--threads`, `--start-method`, `-n`, `-l`.
- **Done when:** a Burmese worker with c=16 uses well under half the memory (summed PSS) of `celery worker -c 16` on the test app under the same I/O-bound load. And the unmodified Django test app, running on Celery, sends tasks that a Burmese worker executes. `AsyncResult.get()` returns results and raises for failures. Retried tasks retry and eventually succeed or fail. A real `celery worker` and a Burmese worker can share the queue without losing or duplicating messages.

### Iteration 2: Dashboard v1 (basic task view)

**Status: done** (`870701b`).

- `burmese-py` exposes read-only query functions over `TaskStateStore` and the broker. "Queued" comes from reading the queue lists through the `Broker` trait, because a Celery client records nothing else.
- `burmese.contrib.django`:
  - Custom admin views (via `AdminSite.get_urls`, with a placeholder admin entry, following the django-rq pattern).
  - Task list with state filter: queued, running, succeeded, failed, retried/requeued.
  - Task detail: name, args/kwargs, result or traceback, timestamps, retries.
  - Tasks that left the queue but have no Burmese lifecycle record (picked up by a real Celery worker) are shown in reduced form from their `celery-task-meta-*` result once it exists, labeled "run by a Celery worker". The task model must allow such partial records. To match a queued task to its result, remember the ids seen in the queue.
  - The test app installs it.
- **Done when:** in the test app's admin, a task can be watched moving from queued → running → succeeded/failed/retried.

### Iteration 3: Dashboard v2 (operations views)

**Status: done** (`d2cfa50`).

- Worker registry: heartbeat records written by each worker through the store, holding hostname, pid, concurrency, queues and last seen.
- Views:
  - Queues with their lengths.
  - Workers, with a count.
  - Running jobs, with the worker and start time.
  - Failed jobs.
- Basic actions on failed jobs: retry, which republishes the same message, and delete.
- **Done when:** these views reflect reality while the test app runs load across two Burmese workers.

### Iteration 4: Task options and reliability

**Status: done** (`4bfe145`).

- `acks_late`, `reject_on_worker_lost`, `acks_on_failure_or_timeout`, `ignore_result`, `track_started` (`STARTED`).
- `soft_time_limit` (`SoftTimeLimitExceeded` raised in the task thread) and `time_limit` (kill the worker process; other in-flight tasks in it get `WorkerLostError`; documented, with `--threads 1` as the Celery-identical option).
- `rate_limit` (per task, per worker).
- Prefetch (`worker_prefetch_multiplier`), cold shutdown, and the Celery config keys that drive these.
- **Done when:** each option behaves as Celery documents, checked against the same task under real Celery.

### Iteration 5: Python package as a drop-in (Celery leaves the environment)

**Status: done** (`b839d91`).

- `from burmese import Celery, shared_task, Task`; `app.task` / `bind=True` / `base=`.
- `.delay()` / `.apply_async()` (`countdown`, `eta`, `expires`, `queue`, `priority`) publishing through Rust.
- `AsyncResult` (`get`, `ready`, `successful`, `state`, `result`, `traceback`) through Rust, with subscribe-based waiting.
- Config loading, including `config_from_object('django.conf:settings', namespace='CELERY')`, `task_routes`, `task_queues`, `task_default_queue`.
- `autodiscover_tasks()`.
- Native `Task.retry()` (`max_retries`, `default_retry_delay`, `autoretry_for`, `retry_backoff`, `retry_jitter`) publishing through Rust.
- The worker loads Burmese apps natively; Celery apps keep working.
- **Done when:** the Django test app switches its imports from `celery` to `burmese`, the same test suite passes with Celery uninstalled, and Burmese clients and real Celery workers still interoperate on the same Redis.

### Iteration 6: Workflows (canvas)

**Status: next.**

- `link` / `link_error`, `chain`, `group` (`celery-taskset-meta-*`), and `chord`, compatible with Celery's native Redis join keys (`.j`, `.t`, `.s`, plus 5.7's `.d`/`.c` claim keys).
- Built-in tasks `celery.map`, `celery.starmap`, `celery.chunks`.
- Dashboard shows parent/child links.
- **Done when:** canvas tests pass in both directions (Burmese client → Celery worker and the reverse), including chords.

### Iteration 7: Built-in scheduler

- Runs inside every worker. A Redis lock (through the abstraction) ensures each scheduled run is sent exactly once across workers.
- Schedules are stored in Redis behind a `ScheduleStore` trait.
- Celery's `beat_schedule` config (crontab, interval) seeds the store once. After that the admin owns every entry. On each start, config entries never seen before are added. Entries edited or deleted in the admin are never restored or overwritten from config. The store must therefore remember which config names it has already seeded, including deleted ones.
- Admin: list, create, edit, pause/resume and delete schedules at runtime, with last and next run times.
- **Done when:** with three workers running, a one-minute schedule fires exactly once per minute, and edits made in the admin take effect without restarting the workers.

### Iteration 8: Celery operational compatibility

- Remote control over pidbox (`celery.pidbox` fanout via pub/sub, replies via list queues): `inspect` (active, reserved, scheduled, stats, ping) and `control`, including **revoke / terminate**.
- Task events on `celeryev` (`-E`), so Flower and `celery events` work against Burmese workers.
- Python signals (`task_prerun`, `task_postrun`, `task_success`, `task_failure`, `task_retry`, `worker_*`, `before_task_publish` / `after_task_publish`).
- **Done when:** `celery -A proj inspect active` and `celery control revoke` work against Burmese workers, and Flower shows their tasks.

### Backlog (unordered)

- Serializers beyond JSON (`pickle`, `msgpack`, `yaml`).
- `global_keyprefix`.
- kombu's atomic-pop and wake-list consume path, once released.
- Protocol v1.
- Compression.
- `solar` schedules.
- A non-Django dashboard.
- asyncio executor for `async def` tasks.
- Free-threaded CPython executor (ship `cp3xxt`/`abi3t` wheels once psycopg 3 supports it).
- jemalloc option for worker processes.
- PyPI publishing (manylinux/macOS wheels, abi3 decision).
- Showing in-flight state for tasks run by real Celery workers (via `celeryev`).

## Left to the builder

- Crate-internal design, async runtime choice and Redis client choice.
- The IPC between the supervisor, zygote and worker processes.
- Burmese's own Redis key schema for dashboard records and the worker registry, and the retention defaults (must not collide with Celery/kombu keys).
- Admin look and feel (stock Django admin styling is fine).
- What to do with messages the worker can't handle yet (non-JSON content type, unknown task name, canvas `embed` before iteration 6). Default to Celery's behavior where it has one: for an unknown task, log, ack and store `FAILURE` (`NotRegistered`), as Celery 5.7's `on_unknown_task` does. Otherwise log clearly and never loop on redelivery.
