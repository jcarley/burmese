# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

## Project goal

Burmese is a Rust replacement for the Python background job runner [Celery](https://github.com/celery/celery) ([docs](https://docs.celeryq.dev/en/stable/getting-started/introduction.html)). It aims to be a **drop-in replacement**: Python users should be able to keep Celery's conventions and API (app objects, `@app.task` decorators, `.delay()` / `.apply_async()`, `AsyncResult`, configuration keys, worker CLI semantics) with Burmese doing the work underneath.

- **Python integration** goes through [PyO3](https://github.com/pyo3/pyo3) ([guide](https://pyo3.rs/main/getting-started), [crate docs](https://pyo3.rs/main/doc/pyo3/)).
- **Redis is the required message broker.** Burmese supports only Redis; there are no plans for RabbitMQ/AMQP, SQS, or other brokers. Even so, all broker access goes through an abstraction layer: core task, worker, and UI logic talk to that interface, and Redis-specific types and assumptions stay inside the Redis implementation.
- **Redis is also the only result backend.** Task results are stored in Redis; Celery's other result backends (database/SQLAlchemy, Mongo, S3, etc.) are out of scope. Result storage sits behind its own abstraction, same rule as the broker.
- When deciding behavior, defaults, naming, or message/wire formats, match Celery's documented behavior unless there's a deliberate, documented reason not to. Compatibility with Celery's task message protocol is what lets Burmese and Celery processes interoperate on the same broker.
- **Burmese ships with a built-in web UI**, which Celery lacks (Celery users reach for the separate Flower project). It's inspired by [Sidekiq's Web UI](https://github.com/sidekiq/sidekiq/wiki/Monitoring) from the Ruby/Rails world, but built as a **Django admin module** (`burmese.contrib.django`, added to `INSTALLED_APPS`) using custom admin views, since task data lives in Redis rather than Django models. The UI is Django-only for now; non-Django Celery apps get no UI. It must read through the Python package → PyO3 → core abstractions, never by querying Redis directly.
- **Scheduled (periodic) jobs are built in**: no separate beat process or django-celery-beat-style package. The scheduler runs inside workers with a Redis lock so each run fires exactly once, schedules live in Redis, and they're editable at runtime from the admin module. Celery's `beat_schedule` config is accepted as input.
- **Low memory per unit of concurrency is a core goal.** Celery's one-process-per-slot prefork OOMs memory-limited containers. Burmese runs tasks as M processes × N threads forked from a preloaded, `gc.freeze()`d zygote, with memory-based graceful recycling. Never spawn one fresh interpreter per slot. See `docs/research/2026-12-09-execution-model-memory.md`.
- The feature roadmap and iteration order live in `docs/superpowers/specs/2026-12-09-burmese-roadmap-design.md`. When an iteration lands, mark it done in that file's Progress table and in the status line under the iteration (with the commit).

## Current state

The worker and the drop-in Python package exist: a Cargo workspace (`resolver = "3"`, edition 2024, members `crates/*`) plus a maturin-built Python package, interoperating with real Celery 5.3 and 5.7 producers and workers on the same Redis.

- `crates/burmese-core`: broker-agnostic types and traits (protocol v2 parsing, result meta, task states, in-memory fakes).
- `crates/burmese-redis`: Redis broker/result backend/task state store (the only crate that may use the `redis` crate or name Redis keys).
- `crates/burmese-worker`: tokio supervisor, consumer loop, cgroup v2 sizing, and the M×N process pool (zygote-forked processes × threads, memory guard).
- `crates/burmese-py`: PyO3 extension, built as `burmese._native` (abi3-py310). Its `extension-module` feature is enabled only by maturin, so plain `cargo build/test` links normally.
- `python/burmese/`: the Python package, Celery's API under Celery's import paths, importing no Celery, kombu or billiard (iteration 5): `burmese` (`Celery`, `Task`, `shared_task`, `Queue`, `current_app`; `app.py`, `task.py`), `burmese.exceptions`, `burmese.result` (`AsyncResult`, `EagerResult`), `burmese.states`, `burmese.utils.log`. Config is `_config.Settings` (Celery 5.7's defaults, lowercase keys), routing `_routes.py`, the task stack and current app `_state.py`, exceptions on the wire `_wire.py` (Celery's `exception_to_python`: `sys.modules` only, else a synthesized class). Publishing and waiting go through `_native.Client` (`crates/burmese-py/src/client.rs`: `burmese_core::protocol::build_message` + `Publisher`, `ResultBackend::wait` = SUBSCRIBE then GET), one per process via `_client.client_for` (remade after fork; never in the zygote). `_compat.for_app(app)` gives the worker side (runner, limits, CLI, dashboard) Burmese's or Celery's pieces depending on the app's kind; only a `celery.Celery` app makes Burmese import Celery. `cli.py` (`burmese -A APP worker`) loads the app only to read its config, then re-execs (same PID) into `_supervise.py`, which imports only `_native` (importing it also runs `burmese/__init__.py`, which loads the package's stdlib-only modules, never the app, Celery or Django) and runs the Rust supervisor; the config goes through an inherited unlinked file, never argv/env (credentials). Keep `_supervise` free of app/Celery/Django imports: the supervisor must not hold the app. `_child/` is the zygote and task runner; `_app.py` finds (`find_app`, `celery -A`'s rules) and loads the app and sets up task logging. `pyproject.toml` configures maturin.
- Dev Python is pinned to 3.12 (`.python-version`); `make dev` creates `.venv` with uv and runs `maturin develop`.
- Operational behavior (Redis ≥ 6, PID 1 needs `--init`, which `app.conf` settings are honored or rejected, Redis timeouts, queue defaults, memory limit, delivery caveats) lives in `docs/operations.md`; keep it current when behavior changes.
- Every Redis connection is built through `crates/burmese-redis/src/client.rs`, which applies `RedisConfig.socket_timeout` / `socket_connect_timeout` (defaults 10 s / 5 s, from `broker_transport_options` / `redis_socket_*`); never redis-rs's 0.5 s / 1 s defaults.
- The dashboard is `python/burmese/contrib/django` (Django app label `burmese`, an unmanaged placeholder `Task` model whose `view`/`change` permissions gate viewing and retry/delete, admin views via `TaskAdmin.get_urls`: tasks, queues, workers, POST retry/delete). It goes through `_native.Dashboard` (`crates/burmese-py/src/dashboard.rs`): the `QueueReader` trait (read-only peeking and lengths, `RedisQueueReader`), `TaskStateStore` (`list` over the per-bucket zsets, `TaskBucket` mirrored in the Lua merge; `claim_retry`/`unclaim_retry`/`delete`), `WorkerRegistry` (heartbeats; implemented by `RedisStateStore`, written by `run.rs` every 10 s with a 60 s TTL) and the producer-side `Publisher` trait (`RedisPublisher`, LPUSH by priority), composed by `burmese_core::traits::retry_failed`. A Failed event carries the raw envelope so failures can be retried. `burmese.cli.redis_config` is shared by worker and dashboard so both use the same keys.
- Task options (iteration 4): the zygote (or a spawned worker) resolves each task's options with `burmese._app.task_options` and sends them in its hello; the supervisor reads them as `TaskOptions` through `Executor::options`. The consumer owns acking (`acks_late`, `reject_on_worker_lost`, `acks_on_*`, `Reject`/`Ignore` through `settle`), `ignore_result`, `track_started` and rate limits (`rate.rs` token buckets, held like ETAs, at most `concurrency` held). The pool owns hard time limits (a timer per job; SIGKILL the process; `TimeLimitExceeded` for the job, `WorkerLostError` for its siblings). The child owns soft limits (`_child/limits.py`: SIGALRM on the main thread at `--threads 1`, an async exception otherwise). `Broker::requeue` is kombu's `reject(requeue=True)` (back of the queue). SIGQUIT is a cold shutdown, and cold shutdown restores running `acks_late` messages.
- Without `-Q` the worker consumes `app.amqp.queues` (`task_queues`, else `task_default_queue`); key-changing `broker_transport_options` (`global_keyprefix`, ...) fail at startup.

Running the worker: `make dev`, then `cd testapps/django_app && burmese -A proj worker`. Flags follow Celery: `-c` is total concurrency, `-Q`, `-n`, `-l`; plus the M×N zygote model flags `--processes` (default: cgroup v2 CPU limit, else CPU count), `--threads` (default `ceil(c / processes)`, else 8) and `--start-method fork|spawn` (default fork from the preloaded zygote). `result_backend` may be unset (results are then not stored). Redis for tests: `make up`.

Test layout:
- Rust: unit tests in each crate, integration tests in `crates/*/tests/` (Redis-backed ones need `make up`; some need `BURMESE_PY`, set by `make test-rust`). Golden Celery wire fixtures live in `crates/burmese-core/tests/fixtures/celery-{5.3,5.7}/` (`make fixtures` recaptures them).
- Python (`tests/`): `conftest.py` and `workers.py` are the harness (sample Django app in `testapps/django_app`: `proj`/`sampleapp` on `burmese`, and `celery_peer`, a real-Celery twin registering the same `sampleapp.tasks.*` names; real Celery/Burmese worker subprocesses). `test_celery_baseline.py` runs every baseline test on three legs (`conftest.LEGS`): `celery` (peer app, Celery client and worker: the oracle), `burmese-celery-app` (Celery client, `burmese -A celery_peer worker`) and `burmese` (Burmese client, `burmese -A proj worker`). Tests needing Celery are marked `needs_celery` and skip without it (`make test-no-celery`); `test_testapp_imports.py` keeps `proj`/`sampleapp` free of Celery imports; `test_e2e_interop.py` covers mixed fleets, restore after a crash, round-trips and the PSS memory comparison (Linux only: `make test-linux-memory` runs it in a Docker container, `tests/linux/Dockerfile`; `make test-linux` runs everything there, including the Linux-only cgroup/memory-guard tests).

New crates go under `crates/` and are picked up by the `members` glob. Update this file as more pieces land.

## Commands

```sh
make dev                             # uv venv + install maturin and '.[test,interop]' + maturin develop
make test                            # test-rust + test-python
make test-rust                       # cargo test --workspace (exports BURMESE_PY=.venv/bin/python)
make test-python                     # uv run pytest tests
make lint                            # cargo fmt --check + clippy -D warnings
make test-no-celery                  # Python tests in .no-celery-venv (no celery/kombu/billiard)
make test-matrix                     # make test on Celery 5.3.6 (.matrix-venv-5.3) and latest 5.7 (.venv), then test-no-celery
make test-linux                      # Linux container (2 CPUs, 2 GiB): full Rust + Python suites (needs make up)
make test-linux-memory               # Linux container (2 CPUs, 2 GiB): PSS memory test, Burmese vs Celery
make fixtures                        # recapture golden wire fixtures from real Celery 5.3 and 5.7

cargo build --workspace              # build the whole workspace
cargo test -p <crate> <test_name>    # run a single Rust test (substring match on test path)
cargo test -- --nocapture            # show println! output from tests
cargo clippy --all-targets -- -D warnings
cargo fmt --all

cd testapps/django_app && ../../.venv/bin/burmese -A proj worker -l info   # run the test app's worker

make up                              # start Redis for tests (localhost:6379), waits for healthy
make status                          # docker compose ps
make stop | make down | make cleanup # stop / remove containers / also remove volumes + orphans
```
