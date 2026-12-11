# Iteration 5: Python package as a drop-in — Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** `from burmese import Celery, shared_task, Task` replaces `celery` in an app. Burmese publishes messages and waits on results through Rust. A Burmese worker runs Burmese apps without Celery installed, and still runs Celery apps.

**Architecture:**
- **Rust (`burmese-core`):** builds the Celery protocol v2 envelope (`protocol::build_message`) and gains `ResultBackend::wait`, which waits by subscribing.
- **Rust (`burmese-py`):** exposes both as `_native.Client`, one per process, created on first use and recreated after a fork.
- **Python (`python/burmese`):** the Celery-shaped API (app, config, tasks, routing, `AsyncResult`, retries) on top of that client. The worker's Python side (`_app`, `_child`, `cli`, dashboard) handles both app kinds through one small `_compat` seam.
- **Tests:**
  - The Django test app moves to `burmese`.
  - Today's Celery tasks move to a peer Celery app with the same task names.
  - The baseline runs three legs: real Celery, a Burmese worker on the Celery app, and Burmese end to end.

**Tech Stack:** Rust 2024 (tokio, redis-rs, serde_json, pyo3 abi3-py310), Python 3.10+, Django 5+, maturin. The reference is Celery 5.7 source in `.venv/lib/python3.12/site-packages/celery/` (`app/base.py`, `app/task.py`, `app/amqp.py`, `app/routes.py`, `result.py`, `backends/base.py`, `utils/serialization.py`).

**Spec:** `docs/superpowers/specs/2026-12-09-burmese-roadmap-design.md`, section "Iteration 5: Python package as a drop-in (Celery leaves the environment)".

## Decisions (answers from the user, 2026-12-11: "all recommended")

1. **Tests keep real Celery as the oracle.**
   - Today's Celery-based `sampleapp/tasks.py` moves to a test-only peer app, `testapps/django_app/celery_peer/`, which registers the same task names (`sampleapp.tasks.<fn>`).
   - `sampleapp` is rewritten on `burmese`.
   - The baseline keeps a real-Celery leg (`celery`: peer app, Celery client and worker) and the Burmese legs.
   - Derived: today's `[burmese]` leg (Celery app, Celery client, Burmese worker) stays as `burmese-celery-app`, because it is what proves that Celery apps keep working.
2. **Celery uninstalled.** A new `make test-no-celery` builds `.venv-no-celery` without celery, kombu or billiard and runs the whole suite. The `celery`/`burmese-celery-app` legs and interop tests skip there. `make test-matrix` runs it too.
3. **Module layout mirrors Celery's import paths:**
   - `burmese`: `Celery`, `shared_task`, `Task`, `Queue`, `current_app`;
   - `burmese.exceptions`, `burmese.result` (`AsyncResult`), `burmese.states`, `burmese.utils.log` (`get_task_logger`).
4. **`.get()` exceptions match Celery's `exception_to_python`.**
   - Import `exc_module.exc_type` when it is importable and is a `BaseException` subclass. Otherwise synthesize a class of that name in `exc_module`.
   - Celery, billiard and kombu names map to `burmese.exceptions`.
   - Burmese's own exceptions are written to results under Celery's module names, so Celery clients rebuild them as their own classes.
5. **`AsyncResult` matches Celery.**
   - API: `get(timeout=None, propagate=True)`, `ready`, `successful`, `failed`, `state`/`status`, `result`/`info`, `traceback`, `id`.
   - Waiting is synchronous, by subscribing in Rust.
   - `.get()` inside a task raises `RuntimeError` with Celery's "Never call result.get() within a task!" message.
6. **Retries match Celery:**
   - `max_retries=3`, `default_retry_delay=180`, `MaxRetriesExceededError`;
   - `autoretry_for`, `retry_kwargs`, `retry_backoff`, `retry_backoff_max=600`, `retry_jitter=True`;
   - `retry(throw=False)`.
7. **Publishing inside a task:** one Rust client per worker process, created on first use after the fork, never in the zygote. The zygote must stay single-threaded with no sockets.
8. **Config:**
   - Celery's lowercase names, with Celery's defaults for every key read.
   - `config_from_object` with a module path or an object, plus `namespace`.
   - `conf.update`, and `Celery(main, broker=, backend=, include=)`.
   - No old uppercase names such as `BROKER_URL`.
   - Unknown keys are kept, so the CLI's unsupported-setting warnings still see them.
9. **`task_routes`:** a dict, a list of dicts, glob and `re.compile` patterns, and router callables. The route value supplies `queue` and `priority`. Router classes named by dotted strings are out.
10. **Eager mode:** `task_always_eager`, `task_eager_propagates`, a direct call (`add(2, 3)`) and `.apply()`, all returning an `EagerResult`.
11. **Out of scope:** canvas (`.s()`, `chain`, `group`, `link`) waits for iteration 6. Signals and `revoke` wait for iteration 8. Old-style setting names stay out.

## Global Constraints

- Wire format is Celery/kombu 5.7, message protocol v2, JSON only. A Burmese-published message must match `crates/burmese-core/tests/fixtures/celery-5.7/messages/*.json`, field for field, except volatile values (ids, `origin`, `reply_to`, `delivery_tag`, times).
- Results are read from `celery-task-meta-<id>`. Waiting uses `SUBSCRIBE` on that same name, as Celery clients do.
- Only `crates/burmese-redis` uses the `redis` crate or names Redis keys or channels.
- Every trait change updates the in-memory fakes in `crates/burmese-core/src/memory.rs` (and `disabled.rs`).
- The dashboard goes through `_native`, and never imports `redis` itself.
- Credentials never go through argv or env. The worker config still travels through the inherited unlinked file.
- `_supervise.py` imports only `_native`. The zygote must not start threads or open sockets: no `_native.Client` there.
- No Python package dependencies beyond the standard library at runtime. Django stays optional.
- Python 3.10+, Linux and macOS. Celery 5.3+ must keep working when installed (Celery apps under a Burmese worker, and interop).
- `docs/operations.md` and the "Current state" part of `CLAUDE.md` are updated for every behavior change.

## Done when → proof

| Done-when part | Task | Test |
| --- | --- | --- |
| Django test app imports `burmese`, not `celery` | 9 | `tests/test_testapp_imports.py::test_testapp_has_no_celery_imports` |
| The same suite passes with Celery uninstalled | 9 | `make test-no-celery` (baseline `burmese` leg, runner, CLI, dashboard, e2e) |
| Burmese clients ↔ real Celery workers on the same Redis | 9 | `test_e2e_interop.py::test_burmese_client_celery_worker`, `::test_celery_client_burmese_app_worker`, plus the baseline's three legs |
| The client's messages are Celery's | 1 | `crates/burmese-core/tests/build_message.rs::matches_celery_fixture` |

## Review Focus

1. **The result lands between `GET` and `SUBSCRIBE`.** `.get()` must return at once and never wait for a `PUBLISH` that has already happened. Covered by `wait_finds_result_stored_before_subscribe` (Task 1, memory fake and Redis).
2. **Fork after the client was used** (gunicorn `--preload`, or a test process that forks). The child gets a fresh client and never blocks on the parent's runtime. Covered by `test_client_recreated_after_fork` (Task 2).
3. **Naive `eta`/`expires` datetimes and timezones.** Celery treats a naive `eta` as being in the app's timezone (`enable_utc`, `timezone`). A naive `eta` must not run hours early or late. Covered by `test_naive_eta_uses_app_timezone` (Task 5).
4. **Custom exception classes whose `__init__` doesn't take `*args`.** Rebuilding must not crash `.get()`; fall back like Celery's `create_exception_cls`. Covered by `test_rebuild_exception_with_strict_init` (Task 6).
5. **Ctrl-C during a long `.get()`.** It must raise `KeyboardInterrupt` and not hang until the timeout. Covered by `test_get_is_interruptible` (Task 2).

---

### Task 1: Rust: build Celery messages, wait on results

**Files:**
- Modify: `crates/burmese-core/src/protocol.rs` (add `OutgoingTask`, `build_message`)
- Modify: `crates/burmese-core/src/traits.rs` (`ResultBackend::wait`)
- Modify: `crates/burmese-core/src/memory.rs`, `crates/burmese-core/src/disabled.rs` (fakes)
- Modify: `crates/burmese-redis/src/backend.rs` (Redis `wait`), `crates/burmese-redis/src/client.rs` (a pub/sub connection built with the configured connect timeout)
- Test: `crates/burmese-core/tests/build_message.rs` (new), unit tests in `memory.rs`, `crates/burmese-redis/tests/backend.rs`

**Interfaces:**
- Produces:
  - `pub struct OutgoingTask { pub id: String, pub task: String, pub args: Value, pub kwargs: Value, pub queue: String, pub priority: Option<u8>, pub eta: Option<String>, pub expires: Option<String>, pub expires_in_ms: Option<u64>, pub retries: u32, pub timelimit: (Option<f64>, Option<f64>), pub root_id: String, pub parent_id: Option<String>, pub argsrepr: String, pub kwargsrepr: String, pub origin: String, pub reply_to: String, pub ignore_result: bool, pub shadow: Option<String> }` (`Deserialize`, so Python passes a dict).
    - `eta` and `expires` are ISO strings, which Python formats with the offset as Celery does.
    - `expires_in_ms` becomes `properties.expiration`.
  - `pub fn build_message(t: &OutgoingTask) -> Value`: the full kombu envelope:
    - `body`: base64 of `[args, kwargs, {callbacks, errbacks, chain, chord: null}]`;
    - `content-type` `application/json`, `content-encoding` `utf-8`;
    - every header in the 5.7 fixtures, in the same order;
    - properties `correlation_id`, `reply_to`, `delivery_mode: 2`, `delivery_info {exchange: "", routing_key: queue}`, `priority` (0 when unset), `body_encoding: base64`, and a fresh UUID4 `delivery_tag`.
  - `ResultBackend::wait(&self, task_id: &str, timeout: Option<Duration>) -> Result<Option<ResultMeta>, BackendError>`:
    - returns the meta once its state `is_ready()`;
    - returns `None` on timeout;
    - `RETRY`/`STARTED` metas keep it waiting.

- [ ] **Step 1: Write the failing tests.**
  - `build_message.rs::matches_celery_fixture`: for each of `add`, `countdown`, `expires`, `priority`, `retry` in `fixtures/celery-5.7/messages/`, build from the fixture's own values. Assert the decoded body, the header keys in order, the header values, and the property keys and values are equal. Exclude only `delivery_tag`, which is checked to be a UUID.
  - `build_message.rs::parses_back`: `parse_envelope(build_message(..))` gives the same id, task, args, eta and priority.
  - `memory.rs`:
    - `wait_returns_ready_meta_published_later`: store SUCCESS 50 ms after `wait` starts; `wait` returns it.
    - `wait_finds_result_stored_before_subscribe`: already stored, so it returns at once.
    - `wait_skips_retry_state`: RETRY then SUCCESS; it returns SUCCESS.
    - `wait_times_out_with_none`.
  - `crates/burmese-redis/tests/backend.rs`: the same four, against Redis (`make up`).
- [ ] **Step 2: Run them and see them fail.** `cargo test -p burmese-core build_message wait_; cargo test -p burmese-redis --test backend wait_`. Expected: compile errors (no `build_message`, no `wait`).
- [ ] **Step 3: Implement.**
  - Redis `wait`, in this order:
    1. `SUBSCRIBE celery-task-meta-<id>` on a dedicated pub/sub connection.
    2. Then `GET`. If the stored state is ready, return it.
    3. Otherwise read messages until a ready one arrives, or the deadline.
  - Re-`GET` every `socket_timeout`, so a dropped `PUBLISH` or a reconnect can't wait forever.
  - Memory fake: a `tokio::sync::Notify` signalled by `store`. Disabled backend: `Err(BackendError::Message("no result backend configured"))`.
- [ ] **Step 4: Run Step 2's command again.** Expected: PASS. Then `cargo test --workspace` and `make lint`: PASS.
- [ ] **Step 5: Commit.** `feat(core): build Celery v2 messages and wait on results`

### Task 2: `_native.Client`, and the per-process client in Python

**Files:**
- Create: `crates/burmese-py/src/client.rs`; register it in `crates/burmese-py/src/lib.rs`
- Create: `python/burmese/_client.py`
- Test: `tests/test_client.py` (new)

**Interfaces:**
- Consumes: `build_message`, `OutgoingTask`, `ResultBackend::wait` (Task 1); `redis_settings` / `WorkerConfig` parsing as `Dashboard::new` uses them; `burmese.cli.redis_config`.
- Produces:
  - `_native.Client(config: dict)`, where `config` is the dict `redis_config` returns. Methods:
    - `send(task: dict) -> None`: the `OutgoingTask` fields; builds and LPUSHes through `RedisPublisher`.
    - `get(task_id: str) -> dict | None`: the result meta as JSON-like data.
    - `wait(task_id: str, timeout: float | None) -> dict | None`.
  - `wait` releases the GIL (`py.detach`) and waits in slices of at most 100 ms. Between slices it calls `py.check_signals()`, so Ctrl-C raises.
  - `burmese._client.client_for(conf) -> _native.Client`: cached per `(os.getpid(), broker_url, result_backend)`. A client inherited across a fork is kept alive in an `_orphans` list and never used, the same pattern as `contrib/django/dashboard.py`.

- [ ] **Step 1: Write the failing tests** in `tests/test_client.py` (they need Redis):
  - `test_send_then_peek_matches_celery_shape`: send to queue `celery`; `LINDEX celery 0` parses; the headers have the 5.7 key set.
  - `test_wait_returns_stored_meta`
  - `test_wait_timeout_returns_none`
  - `test_get_is_interruptible`: a thread sends SIGINT after 0.3 s; `wait(id, 30)` raises `KeyboardInterrupt` within 2 s.
  - `test_client_recreated_after_fork`: use the client, `os.fork()`; the child's `client_for(conf)` is a different object and `wait(..., 1)` returns. The child exits 0.
- [ ] **Step 2: Run them and see them fail.** `uv run pytest tests/test_client.py -v`. Expected: `AttributeError: module 'burmese._native' has no attribute 'Client'`.
- [ ] **Step 3: Implement** `client.rs`, using a small multi-thread runtime as `Dashboard` does, then `_client.py`. Run `maturin develop`.
- [ ] **Step 4: Run Step 2's command again.** Expected: PASS.
- [ ] **Step 5: Commit.** `feat(py): _native.Client publishes and waits through Rust`

### Task 3: exceptions, states, task logging

**Files:**
- Create: `python/burmese/exceptions.py`, `python/burmese/states.py`, `python/burmese/utils/__init__.py`, `python/burmese/utils/log.py`, `python/burmese/_wire.py`
- Test: `tests/test_exceptions.py` (new)

**Interfaces:**
- Produces:
  - `burmese.exceptions`: `Retry(message=None, exc=None, when=None)` (with `.exc`, `.when`, `humanize()`), `Reject(reason=None, requeue=False)`, `Ignore`, `SoftTimeLimitExceeded`, `TimeLimitExceeded`, `WorkerLostError`, `NotRegistered` (a `KeyError`), `MaxRetriesExceededError`, `EncodeError`, `TimeoutError`. Their args, base classes and `str()` match Celery's.
  - `burmese.states`: Celery's names, plus `READY_STATES`, `UNREADY_STATES`, `EXCEPTION_STATES`, `PROPAGATE_STATES`, and `IGNORED` / `REJECTED`, which the runner uses.
  - `burmese._wire`:
    - `exception_to_wire(exc) -> dict`: Celery's triple. A Burmese exception reports Celery's module (`celery.exceptions`, `billiard.exceptions` for `WorkerLostError`/`TimeLimitExceeded`, `kombu.exceptions` for `EncodeError`).
    - `exception_from_wire(meta_result: dict) -> BaseException`: Decision 4.
  - `burmese.utils.log.get_task_logger(name)`: a logger whose parent is `logging.getLogger("celery.task")`, as in Celery. `TaskFormatter` fills `%(task_name)s` / `%(task_id)s` from the current task, or `???`.

- [ ] **Step 1: Write the failing tests.**
  - `test_wire_names_are_celerys`: `exception_to_wire(WorkerLostError("x"))["exc_module"] == "billiard.exceptions"`.
  - `test_rebuild_builtin`: a `ValueError` triple comes back as `ValueError("kaboom")`.
  - `test_rebuild_celery_names_without_celery`: the `celery.exceptions` `Retry`/`NotRegistered` triples give the `burmese.exceptions` classes.
  - `test_rebuild_unknown_module_synthesizes`: `exc_module="nope.mod"` gives an instance named `Boom` whose `__module__` is `nope.mod`.
  - `test_rebuild_exception_with_strict_init`: a class whose `__init__(self, a, b)` is given one arg doesn't raise. It falls back to a synthesized class of the same name.
  - `test_task_logger_parent`: `get_task_logger("x").parent.name == "celery.task"`.
- [ ] **Step 2: Run them and see them fail.** `uv run pytest tests/test_exceptions.py -v`. Expected: `ModuleNotFoundError: burmese.exceptions`.
- [ ] **Step 3: Implement**, following Celery 5.7's `exceptions.py`, `backends/base.py` (`exception_to_python`) and `utils/serialization.py` (`create_exception_cls`).
- [ ] **Step 4: Run Step 2's command again.** Expected: PASS.
- [ ] **Step 5: Commit.** `feat(py): burmese.exceptions, states and task logging`

### Task 4: config

**Files:**
- Create: `python/burmese/_config.py`, `python/burmese/_queue.py`
- Test: `tests/test_config.py` (new)

**Interfaces:**
- Produces:
  - `Settings` (a `dict` subclass with attribute access; a missing key falls back to `DEFAULTS`). Methods: `config_from_object(obj, namespace=None)`, `update(...)`, `get(key, default)`.
  - `DEFAULTS`: Celery 5.7's default for every key that Burmese or `burmese.cli` reads. That covers:
    - the `broker_*`, `result_*` and `redis_*` keys `redis_config` reads, including `broker_transport_options`;
    - `task_default_queue`, `task_queues`, `task_routes`, `task_serializer`;
    - the `task_acks_late` family that `Task` defaults read, `task_annotations`;
    - `task_always_eager`, `task_eager_propagates`, `task_default_retry_delay` (180), `task_max_retries` (3), `task_time_limit`, `task_soft_time_limit`, `task_track_started`, `task_ignore_result`, `task_store_errors_even_if_ignored`, `task_default_rate_limit`, `task_reject_on_worker_lost`, `task_acks_on_failure_or_timeout`;
    - `timezone`, `enable_utc`;
    - every `worker_*` key `cli.worker_config` and `_app.setup_logging` read, with Celery's log formats.
  - `namespace="CELERY"` maps `CELERY_BROKER_URL` to `broker_url`. Keys outside the namespace are ignored. Keys inside it but unknown are kept, lowercased.
  - A string `obj` loads `module:attr` or `module.attr` (`django.conf:settings`). It is resolved lazily, on first read, as Celery does, so a Django app can call it before `django.setup()`.
  - `burmese.Queue(name, exchange=None, routing_key=None, **kw)`: a value object with `.name`. `task_queues` also accepts plain strings.

- [ ] **Step 1: Write the failing tests.**
  - `test_defaults_match_celery`: when `celery` is importable, every `DEFAULTS` key equals `celery.app.defaults.DEFAULTS[key]`; skip otherwise.
  - `test_namespace_django_settings`: settings with `CELERY_BROKER_URL` and `CELERY_TASK_ROUTES` give `conf.broker_url` and `conf.task_routes`.
  - `test_lazy_from_object`: `config_from_object` on a string isn't imported until the first read.
  - `test_unknown_keys_kept`
  - `test_queue_objects_and_strings`
- [ ] **Step 2: Run them and see them fail.** `uv run pytest tests/test_config.py -v`. Expected: `ModuleNotFoundError: burmese._config`.
- [ ] **Step 3: Implement.**
- [ ] **Step 4: Run Step 2's command again.** Expected: PASS.
- [ ] **Step 5: Commit.** `feat(py): Celery-compatible app config`

### Task 5: `Celery` app, `Task`, `shared_task`, routing, publishing, eager mode

**Files:**
- Create: `python/burmese/app.py`, `python/burmese/task.py`, `python/burmese/_state.py`, `python/burmese/_routes.py`
- Modify: `python/burmese/__init__.py` (exports)
- Test: `tests/test_app.py` (new)

**Interfaces:**
- Consumes: `Settings`, `Queue` (Task 4); `client_for` (Task 2); `burmese.exceptions` and `_wire` (Task 3).
- Produces:
  - `Celery(main=None, broker=None, backend=None, include=None, set_as_current=True, **kw)`:
    - `.conf`, `.task(*a, **opts)` (with and without arguments), `.tasks` (the registry; reading it finalizes the app);
    - `.autodiscover_tasks(packages=None, related_name="tasks", force=False)`, `.config_from_object`, `.send_task(name, args=None, kwargs=None, **options) -> AsyncResult`, `.AsyncResult(id)`;
    - `.set_current()`, `.finalize()`, `.main`, `.loader.import_default_modules()` (what `_app.load_app` calls).
  - `autodiscover_tasks()` with no packages and Django configured uses `django.apps.apps.get_app_configs()`. Discovery runs at finalize, and a missing `<pkg>.tasks` module is skipped. Finalize runs `django.setup()` first when `DJANGO_SETTINGS_MODULE` is set and Django isn't set up yet (Celery's Django fixup).
  - `shared_task(*a, **opts)`: registers with every app, current and future. Calling it gives the task of `current_app`.
  - `Task`:
    - class attributes defaulting from `app.conf` (`acks_late`, `ignore_result`, `rate_limit`, `time_limit`, `soft_time_limit`, `track_started`, `max_retries`, `default_retry_delay`, `reject_on_worker_lost`, `acks_on_failure_or_timeout`, `store_errors_even_if_ignored`, `autoretry_for`, `retry_kwargs`, `retry_backoff`, `retry_backoff_max`, `retry_jitter`, `serializer`), plus `task_annotations` dicts;
    - `name` (`module.function`), `request` (a thread-local stack: `push_request`, `pop_request`), `run`, `__call__`;
    - `delay`, `apply_async(args=None, kwargs=None, task_id=None, countdown=None, eta=None, expires=None, queue=None, priority=None, time_limit=None, soft_time_limit=None, ignore_result=None, **options) -> AsyncResult`;
    - `apply(args=None, kwargs=None, **options) -> EagerResult`;
    - `AsyncResult(id)`, and the hooks `before_start`, `on_success`, `on_failure`, `on_retry`, `after_return`.
  - `bind=True` passes the task as `self`. `base=` takes a `burmese.Task` subclass.
  - `burmese._state`: `current_app`, `current_task` (a thread-local task stack), `get_current_task()`, `task_join_will_block()` / `_set_task_join_will_block(bool)`.
  - `burmese._routes.route(conf, name, args, kwargs, options) -> dict`: Decision 9. An explicit `queue=` wins, then `task_routes`, then `task_default_queue`.
  - Publishing:
    - `apply_async` builds the `OutgoingTask` dict and calls `client_for(app.conf).send(...)`.
    - `argsrepr`/`kwargsrepr` use `reprlib`-limited `saferepr`, as Celery does.
    - `origin` is `gen<pid>@<hostname>`.
    - `root_id`/`parent_id` come from the current task's request when called inside a task.
    - `countdown` becomes `eta = now(app tz) + countdown`. A naive `eta`/`expires` is read in the app timezone. A number for `expires` means seconds from now. `expires_in_ms` is filled when `expires` is set.
    - When `task_always_eager` is set, the call becomes `apply()`.

- [ ] **Step 1: Write the failing tests** in `tests/test_app.py`. They use a throwaway app on the test Redis DB.
  - `test_task_decorators_and_names`: `@app.task`, `@app.task(bind=True, name="x.y")`, `@shared_task` and `base=` are all registered under the expected names.
  - `test_delay_publishes_celery_message`: `add.delay(2, 3)`; the message in `celery` has `headers.task == "...add"`, the body args are `[2, 3]` and `argsrepr == "(2, 3)"`.
  - `test_apply_async_options`: `countdown` sets `eta`; `expires` sets `properties.expiration`; `priority` lands on the priority list; `queue="other"` lands in list `other`.
  - `test_naive_eta_uses_app_timezone`: with `timezone="America/Chicago"` and `enable_utc=False`, a naive `eta` of 12:00 is published as `12:00-06:00` (or `-05:00`, as daylight saving gives).
  - `test_task_routes_forms`: a dict, a glob, `re.compile` and a callable each route to their queue. An explicit `queue=` wins.
  - `test_eager_mode`: with `task_always_eager`, `add.delay(1, 2).get() == 3` and nothing is published. `task_eager_propagates` re-raises.
  - `test_direct_call_and_apply`: `add(1, 2) == 3`; `boom.apply().failed()`.
  - `test_autodiscover_django`: with `django_app` loaded, `sampleapp.tasks.add` is in `app.tasks` after `autodiscover_tasks()`.
  - `test_task_options_from_conf_and_annotations`: `task_acks_late=True` in conf, plus `task_annotations={"x.y": {"rate_limit": "10/s"}}`, show up on the task.
- [ ] **Step 2: Run them and see them fail.** `uv run pytest tests/test_app.py -v`. Expected: `ImportError: cannot import name 'Celery' from 'burmese'`.
- [ ] **Step 3: Implement**, reading Celery 5.7's `app/base.py` (`send_task`), `app/amqp.py` (`as_task_v2`), `app/task.py` and `app/routes.py` for exact behavior.
- [ ] **Step 4: Run Step 2's command again.** Expected: PASS.
- [ ] **Step 5: Commit.** `feat(py): burmese.Celery app, tasks, routing and publishing`

### Task 6: `AsyncResult`

**Files:**
- Create: `python/burmese/result.py`
- Test: `tests/test_result.py` (new)

**Interfaces:**
- Consumes: `client_for` (Task 2); `exception_from_wire`, `states` (Task 3); `task_join_will_block` (Task 5).
- Produces:
  - `AsyncResult(id, app=None)`: `id`, `state`/`status`, `result`/`info`, `traceback`, `ready()`, `successful()`, `failed()`, `get(timeout=None, propagate=True, disable_sync_subtasks=True)`, `__eq__`/`__hash__` on id.
  - `EagerResult(id, retval, state, traceback=None)`: the same API, with no I/O.
  - `get()` raises `burmese.exceptions.TimeoutError("The operation timed out.")` on timeout.
  - `get()` raises the rebuilt exception for FAILURE/REVOKED when `propagate`, and returns the exception otherwise.
  - `get()` with no result backend raises `NotImplementedError("No result backend is configured...")`, Celery's `DisabledBackend` message.

- [ ] **Step 1: Write the failing tests.** Store metas through `_native.Client`-adjacent fixtures: write `celery-task-meta-*` with `redis_client` in test setup only.
  - `test_get_success`
  - `test_get_failure_raises_original_type`
  - `test_get_propagate_false_returns_exc`
  - `test_get_timeout_raises_timeouterror`
  - `test_pending_state_and_ready`
  - `test_get_inside_task_raises`: with `_set_task_join_will_block(True)`, it raises `RuntimeError` whose message contains "Never call result.get() within a task".
  - `test_revoked_raises`
- [ ] **Step 2: Run them and see them fail.** `uv run pytest tests/test_result.py -v`. Expected: `ModuleNotFoundError: burmese.result`.
- [ ] **Step 3: Implement**, from Celery 5.7's `result.py` (`AsyncResult.get`, `EagerResult`, `assert_will_not_block`).
- [ ] **Step 4: Run Step 2's command again.** Expected: PASS.
- [ ] **Step 5: Commit.** `feat(py): AsyncResult waits through Rust`

### Task 7: `Task.retry` and autoretry

**Files:**
- Modify: `python/burmese/task.py`
- Test: `tests/test_retry.py` (new)

**Interfaces:**
- Consumes: `Task.apply_async`, the request stack (Task 5); `Retry`, `MaxRetriesExceededError` (Task 3).
- Produces:
  - `Task.retry(args=None, kwargs=None, exc=None, throw=True, eta=None, countdown=None, max_retries=None, **options)`. It republishes with the same `task_id`, `retries + 1`, `parent_id` = this request's id, `root_id` from the request, and the request's `timelimit`, `expires`, `priority` and queue (`delivery_info.routing_key`). It then raises `Retry`, or returns it when `throw=False`. Celery 5.7's `signature_from_request` is the reference.
  - The default countdown is `default_retry_delay`.
  - Past `max_retries` (`None` means unlimited), it raises `exc` if given, else `MaxRetriesExceededError`.
  - `request.called_directly` or eager mode runs the retry as an eager `apply`, as Celery does.
  - Autoretry: at decoration time, when `autoretry_for` is set, `run` is wrapped as in Celery's `app/autoretry.py`:
    - backoff `get_exponential_backoff_interval(factor=retry_backoff, retries, maximum=retry_backoff_max, full_jitter=retry_jitter)`;
    - `retry_kwargs` are merged in.

- [ ] **Step 1: Write the failing tests.**
  - `test_retry_republishes_like_celery`: inside a pushed request (id X, retries 0, `root_id` R), `retry(countdown=1)` raises `Retry`. The message in `celery` has id X, `retries` 1, `parent_id` X, `root_id` R and an `eta` about 1 s ahead. Header keys equal the 5.7 `retry.json` fixture's.
  - `test_retry_max_exceeded_raises_exc`
  - `test_retry_max_exceeded_without_exc`: raises `MaxRetriesExceededError`.
  - `test_retry_throw_false_returns`
  - `test_autoretry_backoff_and_jitter`: with `autoretry_for=(ValueError,)`, `retry_backoff=2`, `retry_jitter=False`, the countdown for retry n is `min(2 * 2**n, 600)`.
- [ ] **Step 2: Run them and see them fail.** `uv run pytest tests/test_retry.py -v`. Expected: `AttributeError` / `AssertionError` (no `retry`).
- [ ] **Step 3: Implement.**
- [ ] **Step 4: Run Step 2's command again.** Expected: PASS.
- [ ] **Step 5: Commit.** `feat(py): Task.retry and autoretry publish through Rust`

### Task 8: the worker runs Burmese apps natively

**Files:**
- Create: `python/burmese/_compat.py`
- Modify:
  - `python/burmese/_app.py` (`load_app`, `task_options`, `setup_logging`)
  - `python/burmese/_child/runner.py`, `python/burmese/_child/limits.py`, `python/burmese/_child/zygote.py`
  - `python/burmese/cli.py` (`_unsupported_settings`, the queues read in `run_worker`)
  - `python/burmese/contrib/django/dashboard.py` (`celery_app`)
- Test: `tests/test_child_runner.py`, `tests/test_child_limits.py`, `tests/test_cli.py` (add Burmese-app cases; put `pytest.importorskip("celery")` on Celery-only cases)

**Interfaces:**
- Consumes: everything in Tasks 3–7.
- Produces:
  - `burmese._app.find_app(spec)`: Celery's `find_app` rules (`module:attr`, `module.attr`, a module attribute `app` or `celery`, any single app instance in the module, the `<module>.celery` submodule). It accepts a `burmese.Celery` or a `celery.Celery`, without importing `celery` unless the found app is one.
  - `burmese._compat.for_app(app) -> Compat`, a frozen dataclass with:
    - `exceptions`: Ignore, Reject, Retry, NotRegistered, EncodeError, SoftTimeLimitExceeded classes;
    - `states`, `task_stack`, `task_has_custom(task, attr)`, `set_join_will_block(bool)`, `install_stack_protection()`, `task_formatter`, `rate(str) -> float | None`, `queues(app) -> list[str]`, `signals_hooked(app) -> list[str]`;
    - `einfo() -> (traceback_str)`.
  - Burmese apps get native implementations. Celery apps get today's Celery ones, imported lazily.
  - `runner.execute(app, job)` and `limits.soft_limit(...)` use `for_app(app)`, cached per app. Outcomes from Burmese exceptions use `_wire.exception_to_wire`, so the stored `exc_module` is Celery's.
  - `cli.run_worker` reads queues through `Compat.queues` (it no longer reads `app.amqp.queues` directly). The signal warning is empty for Burmese apps.
  - The dashboard's `celery_app()` resolves `BURMESE_CELERY_APP` with `find_app`. Otherwise it uses `burmese._state.current_app` when set, else Celery's `current_app`.

- [ ] **Step 1: Write the failing tests.**
  - `test_child_runner.py`: `test_burmese_app_success_failure_retry`. A throwaway `burmese.Celery` app with `add`, `boom` and `retry_once` tasks run through `execute()` gives SUCCESS, FAILURE (exc triple `ValueError`/`builtins`) and RETRY (and the retry message is published).
  - `test_child_runner.py`: `test_burmese_app_reject_ignore`. `burmese.exceptions.Reject(requeue=True)` gives REJECTED with requeue; `Ignore` gives IGNORED.
  - `test_child_limits.py`: `test_soft_limit_raises_burmese_class_for_burmese_app`.
  - `test_cli.py`:
    - `test_find_app_burmese_forms`: `proj`, `proj.celery`, `proj.celery:app` all find the Burmese app.
    - `test_worker_config_burmese_app_queues`: `task_queues=[Queue("a"), "b"]` gives queues `["a", "b"]`.
  - `test_child_runner.py`: `test_task_options_burmese_app`, the same expectations as `test_task_options_resolves_celery_attributes`.
- [ ] **Step 2: Run them and see them fail.** `uv run pytest tests/test_child_runner.py tests/test_child_limits.py tests/test_cli.py -v`. Expected: the new tests FAIL. The existing ones still PASS.
- [ ] **Step 3: Implement.**
- [ ] **Step 4: Run Step 2's command again**, then `make test`. Expected: PASS.
- [ ] **Step 5: Commit.** `feat(worker): run burmese apps natively; Celery apps keep working`

### Task 9: switch the test app; Celery peer; three-leg baseline; no-Celery run; interop

**Files:**
- Create: `testapps/django_app/celery_peer/__init__.py`, `celery_peer/celery.py`, `celery_peer/tasks.py` (today's `sampleapp/tasks.py`, moved with `git mv` so history follows it, using a local `task(**opts)` decorator that registers `name=f"sampleapp.tasks.{fn.__name__}"`)
- Modify:
  - `testapps/django_app/proj/celery.py`, `sampleapp/tasks.py` (rewritten on `burmese`)
  - `proj/settings.py` (`from burmese import Queue`)
  - `celery_peer/celery.py` (converts `task_queues` names to `kombu.Queue`)
- Modify:
  - `tests/conftest.py`, `tests/workers.py` (`start_celery_worker(app="celery_peer")`, `start_burmese_worker(app="proj")`, plus fixtures `leg`, `client_app` and `tasks`)
  - `tests/test_celery_baseline.py` (legs `celery`, `burmese-celery-app`, `burmese`; use the `tasks`/`client_app` fixtures)
  - `tests/test_e2e_interop.py`, `tests/test_dashboard.py`, `tests/test_worker_procs.py`, `tests/capture_fixtures.py` (the peer app)
- Modify: `pyproject.toml` (the `test` extra drops celery; a new `interop` extra holds `celery[redis]>=5.3`), `Makefile` (`dev` installs `.[test,interop]`; a new `test-no-celery`; `test-matrix` also runs `test-no-celery`)
- Create: `tests/test_testapp_imports.py`

**Interfaces:**
- Consumes: everything above.
- Produces the legs:
  - `celery`: the peer app, with a Celery client and a Celery worker;
  - `burmese-celery-app`: the peer app, with a Celery client and `burmese -A celery_peer worker`;
  - `burmese`: `proj` (Burmese), with a Burmese client and `burmese -A proj worker`.
- Legs that need Celery are skipped when `celery` can't be imported, with the reason "Celery not installed".

- [ ] **Step 1: Write the failing tests.**
  - `test_testapp_imports.py::test_testapp_has_no_celery_imports`: no `import celery|kombu|billiard` / `from celery|kombu|billiard` under `testapps/django_app/{proj,sampleapp}`.
  - `test_e2e_interop.py::test_burmese_client_celery_worker`: `sampleapp.tasks.add.delay(2, 3).get(timeout=10) == 5`, with only a real Celery worker (peer) running. Its log names the task.
  - `test_e2e_interop.py::test_celery_client_burmese_app_worker`: the peer app's `add.delay(2, 3).get() == 5`, with only `burmese -A proj worker` running.
  - `test_e2e_interop.py::test_burmese_retry_runs_on_celery_worker`: `retry_then_succeed` sent by Burmese, run by Celery, returns `"ok after 2"`.
- [ ] **Step 2: Run them and see them fail.** `uv run pytest tests/test_testapp_imports.py tests/test_e2e_interop.py -k "testapp or client" -v`. Expected: FAIL (the test app still imports celery; there is no peer app).
- [ ] **Step 3: Implement.**
  - Do the move and the rewrite.
  - `sampleapp`'s `after_fork_ran` uses billiard. Its test moves to the `burmese-celery-app` leg only (it is about Celery apps), and the Burmese `sampleapp` drops that task.
  - Then rebuild: `make dev`.
- [ ] **Step 4: Run all of `make test`, then `make test-no-celery`.** Expected: both PASS. In the no-Celery run, the `celery` and `burmese-celery-app` legs and the interop tests report SKIPPED, and nothing else is skipped beyond today's 2. Then `make test-matrix`: PASS on Celery 5.3.6 and 5.7.
- [ ] **Step 5: Commit.** `test: test app on burmese, Celery peer app, three-leg baseline, no-Celery run`

### Task 10: docs

**Files:**
- Modify: `README.md` (a "Moving from Celery" section: the import table; Status, Requirements and "What isn't supported yet" updated; Celery is no longer required), `docs/operations.md` (client behavior: publishing, waiting, eager mode, routing; supported config keys), `CLAUDE.md` ("Current state": the package API, `_native.Client`, `_compat`, the test legs, `make test-no-celery`)

- [ ] **Step 1: Write the docs.** Every claim names behavior that a test from Tasks 1–9 covers.
- [ ] **Step 2: Run `make lint && make test`.** Expected: PASS.
- [ ] **Step 3: Commit.** `docs: iteration 5, the burmese package as a drop-in`
