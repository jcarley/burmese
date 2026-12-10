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
- The feature roadmap and iteration order live in `docs/superpowers/specs/2026-12-09-burmese-roadmap-design.md`.

## Current state

A Cargo workspace (`resolver = "3"`, edition 2024, members `crates/*`) plus a maturin-built Python package.

- `crates/burmese-core`: broker-agnostic types and traits.
- `crates/burmese-redis`: Redis broker/result backend (the only crate that may use the `redis` crate).
- `crates/burmese-worker`: worker supervisor and process pool (`sizing`, `config`, `ipc`, `pool`). The pool talks to `python -m burmese._child {zygote|worker}` (`python/burmese/_child/`) over newline-delimited JSON on a Unix socket; its integration tests need `BURMESE_PY` (`make test-rust` sets it).
- `crates/burmese-py`: PyO3 extension, built as `burmese._native` (abi3-py310). Its `extension-module` feature is enabled only by maturin, so plain `cargo build/test` links normally.
- `python/burmese/`: the Python package. `cli.py` is the `burmese -A APP worker` CLI (also `python -m burmese`); it loads the app only to read config, then calls `_native.run_worker`, which runs `burmese_worker::run` (tokio supervisor, zygote-forked pool, consumer, SIGINT/SIGTERM warm then cold shutdown). `_child/` holds the zygote and worker-process code. `pyproject.toml` configures maturin; `tests/` holds pytest tests (`tests/workers.py` starts Celery or Burmese workers as subprocesses).
- Dev Python is pinned to 3.12 (`.python-version`); `make dev` creates `.venv` with uv and runs `maturin develop`.

New crates go under `crates/` and are picked up by the `members` glob. Update this file as more pieces land.

## Commands

```sh
make dev                             # uv venv + install maturin and '.[test]' + maturin develop
make test                            # test-rust + test-python
make test-rust                       # cargo test --workspace (exports BURMESE_PY=.venv/bin/python)
make test-python                     # uv run pytest tests
make lint                            # cargo fmt --check + clippy -D warnings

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
