# Iterations 0–1: Foundations and Worker MVP Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Restructure the repo into the Burmese layout, add a Django test app running on real Celery, and build a Burmese worker that consumes, runs and records tasks published by that unmodified Celery app, interoperating with real Celery workers on the same Redis.

**Architecture:**
- **Rust core.** `burmese-core` holds the Celery protocol-v2 types, task states, result-meta encoding, and the `Broker` / `ResultBackend` / `TaskStateStore` traits.
- **Redis.** `burmese-redis` is the only crate that touches Redis.
- **Worker.** `burmese-worker` runs a tokio supervisor that consumes, holds ETA messages, acks, records and stores results. It dispatches jobs over a Unix-socket JSON-lines protocol to M Python worker processes, each running N threads. The workers are forked from a single-threaded, preloaded and `gc.freeze()`d **zygote** process, so the imported app is shared copy-on-write. A memory guard drains and re-forks workers that grow too large.
- **Python side.** The worker starts from the `burmese` Python package (`burmese -A proj worker`). The package imports the user's Celery app for config, then calls into Rust (`burmese._native.run_worker`) with the GIL released. The zygote imports the same app once. Worker threads run the task functions with Celery's request context and Task hooks.

**Tech Stack:**
- Rust: edition 2024, tokio, tokio-util (`CancellationToken`), libc (`getrusage`), `redis` crate (tokio + connection-manager), serde/serde_json, base64, uuid, chrono, thiserror, async-trait, tracing.
- Python bridge: pyo3 (abi3-py310) built with maturin; uv for the Python environment.
- Python libraries: pytest, psutil (memory measurement in tests), Django ≥5.0, Celery ≥5.3 (test app and fixtures).

**Spec:** `docs/superpowers/specs/2026-12-09-burmese-roadmap-design.md` (Iterations 0 and 1, plus the **Execution model** section). Research behind the execution model: `docs/research/2026-12-09-execution-model-memory.md`.

## Global Constraints

- Redis is the only broker and result backend. Only `burmese-redis` may depend on the `redis` crate or name Redis keys.
- Wire target is Celery/kombu 5.7.x, message protocol v2, JSON serializer. The worker must also work with installed **Celery 5.3+**; CI tests 5.3 and 5.7.
- Default queue `celery`. Priority sub-lists are `<queue>\x06\x16<step>` with steps `[0,3,6,9]`, and 0 is the highest priority.
- kombu ack-emulation keys are `unacked` (hash), `unacked_index` (zset) and `unacked_mutex`. `visibility_timeout` default is 3600s, `unacked_mutex_expire` is 300s. Restored messages are `RPUSH`ed with `redelivered: true` set.
- Results use `SETEX celery-task-meta-<id> <result_expires> <json>` then `PUBLISH celery-task-meta-<id> <json>`. `result_expires` defaults to 86400. A stored `SUCCESS` is never overwritten.
- JSON exceptions are `{"exc_type", "exc_message": <args list>, "exc_module"}`. Special types use kombu's `{"__type__": ..., "__value__": ...}` encoding.
- Ack is early (when the task is handed to a worker thread), as in Celery's default. ETA-held messages stay in `unacked`.
- Python ≥3.10, Django ≥5.0. Linux and macOS only.
- Burmese-owned Redis keys use the prefix `burmese:` and must never collide with Celery/kombu keys.
- **Execution model:** M processes × N threads, forked from a preloaded zygote. Never spawn one fresh interpreter per concurrency slot. The tokio supervisor never forks, and the zygote never starts threads.
- **Sizing:** `-c` is the total number of concurrent tasks. `--processes` defaults to the cgroup v2 `cpu.max` limit, rounded up, else the CPU count. `--threads` defaults to `ceil(c / processes)`, or 8 when `-c` isn't given (then c = processes × 8). In-flight jobs never exceed c.
- **Memory guard:** a worker whose peak RSS (`ru_maxrss`, as Celery measures it) exceeds the limit after a job is drained and re-forked. The limit is `worker_max_memory_per_child` (KiB) if set, else `(0.8 × memory.max − supervisor RSS) / processes` when cgroup v2 `memory.max` is set, else no limit. `worker_max_tasks_per_child` drains the same way.
- Dev Python is pinned to 3.12 in `.python-version`, because Celery 5.3 doesn't support newer versions.

## Review Focus

1. **A task returns a value JSON can't encode** (a `set`, a model instance). Expect `FAILURE` stored with `exc_type: "EncodeError"`, `exc_module: "kombu.exceptions"`, and the worker keeps running. Covered in Task 10.
2. **A task writes to stdout/stderr or logs heavily.** This must not corrupt worker IPC, which is why IPC uses a dedicated socket and not stdio. Covered in Task 11 and the Task 14 e2e.
3. **A task kills its process** (`os._exit`, segfault, OOM). Expect `FAILURE` with `exc_type: "WorkerLostError"`, `exc_module: "billiard.exceptions"`; the worker process is re-forked and later tasks run. Every other task in flight on that process also gets `WorkerLostError`. Covered in Task 11.
4. **Concurrent bound tasks in one process** (threads). Each must see its own `self.request` (id, retries), and `self.retry()` must republish the right task. Covered in Task 11.
5. **Redis drops the connection or restarts** while the worker is idle. Expect the worker to reconnect and keep consuming, not exit. Covered in Task 7.
6. **Non-ASCII and large arguments** (a 1 MB string, emoji, nested dicts, datetime/Decimal/UUID args). Expect them to round-trip unchanged into the task function. Covered in Tasks 4 and 10.

---

## File Structure

```
Cargo.toml                         # workspace: members = crates/*
pyproject.toml                     # maturin, module-name burmese._native
.python-version                    # 3.12
Makefile                           # + dev, test, test-rust, test-python, lint, fixtures
crates/burmese-core/src/
  lib.rs
  protocol.rs                      # Envelope, TaskMessage, parsing (Task 4)
  state.rs                         # TaskState (Task 5)
  result.rs                        # ResultMeta, ExceptionInfo (Task 5)
  traits.rs                        # Broker, ResultBackend, TaskStateStore, Delivery, TaskEvent (Task 6)
  memory.rs                        # in-memory fakes, feature "testing" (Task 6)
crates/burmese-core/tests/
  fixtures/celery-5.3/, celery-5.7/   # captured messages/results (Task 3)
  golden.rs
crates/burmese-redis/src/
  lib.rs, keys.rs, broker.rs (Task 7), restore.rs (Task 8), backend.rs, state_store.rs (Task 9)
crates/burmese-worker/src/
  lib.rs, config.rs, ipc.rs, pool.rs (Task 11), consumer.rs (Task 12), run.rs (Task 13)
crates/burmese-py/src/
  lib.rs                           # #[pymodule] _native
  convert.rs                       # PyAny <-> serde_json::Value, kombu special types (Task 10)
python/burmese/
  __init__.py, __main__.py, cli.py (Task 13), _app.py (Task 10)
  _child/__init__.py, __main__.py, runner.py (Task 10), zygote.py, worker.py (Task 11)
testapps/django_app/
  manage.py, proj/{__init__,settings,celery,urls}.py, sampleapp/{__init__,tasks}.py
tests/                              # pytest (integration + e2e)
  conftest.py, workers.py, test_import.py, test_celery_baseline.py, test_child_runner.py, test_worker_procs.py,
  test_e2e_interop.py, capture_fixtures.py
```

---

## Iteration 0: Foundations

### Task 1: Workspace restructure and maturin build

**Files:**
- Delete: `crates/app/`
- Create: `crates/burmese-{core,redis,worker,py}/Cargo.toml` + `src/lib.rs`, `pyproject.toml`, `.python-version`, `python/burmese/__init__.py`, `tests/test_import.py`
- Modify: `Cargo.toml`, `Makefile`, `.gitignore`, `CLAUDE.md` (Current state + Commands)

**Interfaces:**
- Produces: the Python module `burmese._native`, exposing `version() -> str` (`env!("CARGO_PKG_VERSION")`). `burmese.__version__` re-exports it.
- Produces Makefile targets:
  - `dev`: `uv venv` (if missing), `uv pip install -e '.[test]'`, then `maturin develop`.
  - `test-rust`: `cargo test --workspace`.
  - `test-python`: `uv run pytest tests`.
  - `test`: both.
  - `lint`: `cargo fmt --check`, clippy with `-D warnings`.
  - Each target needs a `## comment` so `make help` lists it.

- [ ] **Step 1: Write the failing test** `tests/test_import.py`

```python
import burmese

def test_native_module_imports():
    assert burmese.__version__ == burmese._native.version()
    assert burmese.__version__  # non-empty
```

- [ ] **Step 2: Run `uv run pytest tests/test_import.py`.** Expected: FAIL (no module `burmese`).
- [ ] **Step 3: Create the workspace.**
  - Root `Cargo.toml`: `members = ["crates/*"]`, `resolver = "3"`, `[workspace.package] edition = "2024"`, and shared `[workspace.dependencies]` for every crate listed in Tech Stack.
  - `burmese-py`: `crate-type = ["cdylib"]`; pyo3 features `extension-module`, `abi3-py310`.
  - `pyproject.toml`:
    - build-backend maturin; `[tool.maturin] python-source = "python"`, `manifest-path = "crates/burmese-py/Cargo.toml"`, `module-name = "burmese._native"`.
    - `requires-python = ">=3.10"`.
    - `[project.optional-dependencies]`: `django = ["django>=5.0"]`, `test = ["pytest", "psutil", "celery[redis]>=5.3", "django>=5.0", "redis"]`.
    - `[project.scripts] burmese = "burmese.cli:main"`. Leave `cli.py` as a stub that raises `SystemExit("not implemented")` until Task 13.
  - Add `.venv/` to `.gitignore`.
- [ ] **Step 4: Run `make dev && make test`.** Expected: PASS, and `cargo build --workspace` is clean.
- [ ] **Step 5: Update `CLAUDE.md`.** Describe the new layout and the new make targets; drop the "no PyO3/maturin" line. Then commit: `chore: restructure into burmese crates + maturin python package`.

### Task 2: Django test app on real Celery, with the pytest worker harness

**Files:**
- Create: `testapps/django_app/**`, `tests/conftest.py`, `tests/workers.py`, `tests/test_celery_baseline.py`

**Interfaces:**
- Produces the sample tasks in `sampleapp/tasks.py`, all `@shared_task`:
  - `add(x, y)`
  - `boom(msg)`: raises `ValueError(msg)`.
  - `retry_then_succeed(self)` (`bind=True`, `max_retries=3`): while `self.request.retries < 2` it calls `raise self.retry(countdown=1)`; on the third attempt it returns `"ok after 2"`.
  - `always_retry(self)` (`bind=True`, `max_retries=2`): `raise self.retry(exc=RuntimeError("nope"), countdown=1)`.
  - `sleep_for(seconds)`
  - `echo(value)`: returns its argument.
  - `noisy()`: prints 10k lines to stdout and stderr, then returns `"quiet"`.
  - `die()`: `os._exit(1)`.
  - `unencodable()`: returns `{1, 2}`.
  - `whoami(self, delay)` (`bind=True`): sleeps `delay` seconds, then returns `[self.request.id, self.request.retries]`.
  - `hog(mb)`: appends a `bytearray(mb * 2**20)` to a module-level list (it is never freed), then returns `mb`.
  - `count_users()`: returns `User.objects.count()`, which touches the ORM (run `migrate` in the session fixture).
  - `hooked(x)`: `base=HookedTask`. `HookedTask` overrides `before_start`, `on_success`, `on_failure`, `on_retry` and `after_return`. Each hook does `RPUSH testapp:hooks:<task_id> <hook name>` on the test Redis (via `redis.Redis.from_url(settings.CELERY_BROKER_URL)`).
- Settings: `CELERY_BROKER_URL` and `CELERY_RESULT_BACKEND` both come from env `BURMESE_TEST_REDIS_URL`, default `redis://localhost:6379/15`.
  - `proj/celery.py` is the standard Django setup: `app = Celery("proj")`, `config_from_object("django.conf:settings", namespace="CELERY")`, `autodiscover_tasks()`.
- Produces in `tests/workers.py`:
  - `start_celery_worker(concurrency=2) -> subprocess.Popen`: runs `celery -A proj worker -P prefork -c N -l info` with `cwd=testapps/django_app`.
  - `start_burmese_worker(concurrency=2, extra_args=()) -> subprocess.Popen`, used from Task 13 on.
  - `stop_worker(proc, timeout=10) -> None`: SIGTERM, then SIGKILL after the timeout.
  - `wait_for(pred, timeout=15) -> None`.
- Produces in `tests/conftest.py`:
  - Session fixture `django_app`: puts `testapps/django_app` on `sys.path`, sets `DJANGO_SETTINGS_MODULE=proj.settings`, calls `django.setup()`, returns `proj.celery.app`.
  - Autouse fixture `clean_redis`: `FLUSHDB` on the test Redis before each test.
  - Fixture `redis_client`.
  - Skip everything with a clear message if Redis isn't reachable ("run `make up`").

- [ ] **Step 1: Write failing tests** in `tests/test_celery_baseline.py`. They use a real Celery worker fixture and pin the reference behavior that Burmese must later match.

```python
def test_add_roundtrip(django_app, celery_worker):
    assert add.delay(2, 3).get(timeout=10) == 5

def test_failure_raises_original_type(django_app, celery_worker):
    with pytest.raises(ValueError, match="kaboom"):
        boom.delay("kaboom").get(timeout=10)

def test_retry_then_succeed(django_app, celery_worker):
    assert retry_then_succeed.delay().get(timeout=20) == "ok after 2"

def test_always_retry_ends_in_failure(django_app, celery_worker):
    with pytest.raises(RuntimeError, match="nope"):
        always_retry.delay().get(timeout=20)

def test_unknown_task_fails(django_app, celery_worker):
    with pytest.raises(Exception) as ei: django_app.send_task("nope.missing").get(timeout=10)
    assert type(ei.value).__name__ == "NotRegistered"

def test_expired_is_revoked(django_app, celery_worker):
    r = add.apply_async((1, 1), expires=datetime.now(UTC) - timedelta(seconds=1))
    with pytest.raises(Exception) as ei: r.get(timeout=10)
    assert r.state == "REVOKED"

def test_die_reports_worker_lost(django_app, celery_worker):
    with pytest.raises(Exception) as ei: die.delay().get(timeout=15)
    assert type(ei.value).__name__ == "WorkerLostError"
    assert add.delay(1, 1).get(timeout=10) == 2

def test_unencodable_fails_cleanly(django_app, celery_worker):
    with pytest.raises(Exception) as ei: unencodable.delay().get(timeout=10)
    assert type(ei.value).__name__ == "EncodeError"

def test_orm_task(django_app, celery_worker):
    assert count_users.delay().get(timeout=10) == 0

def test_hooks_fire(django_app, celery_worker, redis_client):
    r = hooked.delay(1); r.get(timeout=10)
    assert redis_client.lrange(f"testapp:hooks:{r.id}", 0, -1) == [b"before_start", b"on_success", b"after_return"]
```

  The `celery_worker` fixture lives in `conftest.py`: it starts the worker with `start_celery_worker` and stops it on teardown.
- [ ] **Step 2: Run `uv run pytest tests/test_celery_baseline.py`.** Expected: FAIL (`testapps` missing).
- [ ] **Step 3: Create the Django project, tasks, settings and harness** with the interfaces above. Keep `INSTALLED_APPS` minimal: contrib admin/auth/contenttypes/sessions/messages/staticfiles plus `sampleapp`, on SQLite.
- [ ] **Step 4: Run `make up && uv run pytest tests/test_celery_baseline.py -v`.** Expected: 10 passed. If real Celery disagrees with an assertion here (e.g., the exception type name), real Celery is the oracle: fix the test, and record the actual behavior for the Burmese tasks that reference it.
- [ ] **Step 5: Commit:** `test: django test app on real celery + worker harness`.

### Task 3: Golden fixture capture from real Celery (5.3 and 5.7)

**Files:**
- Create: `tests/capture_fixtures.py`, `crates/burmese-core/tests/fixtures/celery-{5.3,5.7}/{messages,results}/*.json`
- Modify: `Makefile` (target `fixtures`)

**Interfaces:**
- Produces: one file per case. `messages/<case>.json` holds the exact string LPUSHed to the queue, captured with `LRANGE` before any worker runs. `results/<case>.json` holds the exact value of `celery-task-meta-<id>` after a real Celery worker processed the case.
- Cases:

| Case | Call | Captured |
|---|---|---|
| `add` | `add.delay(2, 3)` | message, result |
| `boom` | `boom.delay("kaboom")` | message, result (FAILURE) |
| `countdown` | `add.apply_async((1, 1), countdown=30)` | message only |
| `expires` | `add.apply_async((1, 1), expires=60)` | message only |
| `priority` | `add.apply_async((1, 1), priority=6)` | message (captured from the `celery\x06\x166` list) |
| `types` | `echo.delay({"dt": datetime(2026, 1, 2, 3, 4, 5, tzinfo=UTC), "d": Decimal("1.50"), "u": UUID(int=1), "s": "ünïcødé 🐍"})` | message, result |
| `retry` | `always_retry.delay()` | the republished retry message (a live worker pops it at once, so read it from the `unacked` hash during the 1s countdown); the RETRY state, read between attempts by polling the key; the final FAILURE |
| `revoked` | `add.apply_async((1, 1), expires=datetime.now(UTC) - timedelta(seconds=1))` | result (REVOKED) |
| `unknown` | `app.send_task("nope.missing")` | result (FAILURE NotRegistered) |
| `unacked` | `HGET unacked <tag>` while a Celery worker holds the `countdown` message | unacked entry |

- `make fixtures` runs the script twice: in a uv env with `celery==5.3.6`, then with the latest `celery>=5.7,<5.8`. Each run writes to the matching directory. `pip freeze | grep -iE 'celery|kombu'` goes into `fixtures/celery-X/VERSIONS.txt`.

- [ ] **Step 1: Write the capture script** with a `--out DIR` argument. It flushes the DB per case and reuses `tests/workers.py`.
- [ ] **Step 2: Run `make fixtures`.** Expected: both directories populated, and every message file parses as JSON with `headers.task` present.
- [ ] **Step 3: Read the files and note any difference between 5.3 and 5.7** (e.g., the `date_done` format, extra headers like `stamps`) in `crates/burmese-core/tests/fixtures/README.md`. Later golden tests read that note.
- [ ] **Step 4: Commit:** `test: capture celery 5.3/5.7 wire fixtures`.

---

## Iteration 1: Worker MVP

### Task 4: Protocol v2 message parsing (`burmese-core::protocol`)

**Files:**
- Create: `crates/burmese-core/src/protocol.rs`, `crates/burmese-core/tests/golden.rs`

**Interfaces:**
- Produces:

```rust
pub struct Envelope { pub raw: serde_json::Value }          // exact payload as received; re-pushed verbatim on restore
pub struct TaskMessage {
    pub id: String, pub task: String,
    pub args: Vec<Value>, pub kwargs: Map<String, Value>, pub embed: Embed,
    pub eta: Option<DateTime<Utc>>, pub expires: Option<DateTime<Utc>>,
    pub retries: u32, pub root_id: Option<String>, pub parent_id: Option<String>,
    pub group: Option<String>, pub timelimit: (Option<f64>, Option<f64>),  // (hard, soft)
    pub argsrepr: Option<String>, pub kwargsrepr: Option<String>, pub origin: Option<String>,
    pub ignore_result: bool, pub priority: Option<u8>,
    pub delivery_info: DeliveryInfo,         // exchange, routing_key, redelivered
    pub reply_to: Option<String>, pub correlation_id: Option<String>,
    pub headers: Map<String, Value>,         // all headers, for building the child request
}
pub struct Embed { pub callbacks: Option<Value>, pub errbacks: Option<Value>, pub chain: Option<Value>, pub chord: Option<Value> }
impl Embed { pub fn has_workflow(&self) -> bool }   // true if any field is a non-null, non-empty value
pub fn parse_envelope(bytes: &[u8]) -> Result<(Envelope, TaskMessage), ProtocolError>;
#[derive(thiserror::Error)] pub enum ProtocolError {
    InvalidJson(String), UnsupportedContentType(String), UnsupportedBodyEncoding(String),
    UnsupportedProtocol /* no `task` header: protocol v1 */, MissingField(&'static str), InvalidBody(String),
}
```

- Leave args/kwargs as kombu-JSON `Value`s; do not interpret `__type__` dicts in Rust. Decoding them is Python's job (Task 10).
- Parse `eta` and `expires` from ISO 8601 with or without an offset. A naive time is UTC (Celery's behavior when `enable_utc=True`, the default).

- [ ] **Step 1: Write failing tests** in `golden.rs`. Each test iterates over both fixture directories (helper `fn each_version(f: impl Fn(&Path))`).

```rust
#[test] fn parses_add() { each_version(|d| { let (_, m) = parse_envelope(&read(d, "messages/add.json")).unwrap();
    assert_eq!(m.task, "sampleapp.tasks.add"); assert_eq!(m.args, vec![json!(2), json!(3)]);
    assert_eq!(m.retries, 0); assert_eq!(m.delivery_info.routing_key, "celery"); assert!(!m.embed.has_workflow()); }) }
#[test] fn parses_countdown_as_eta() { /* m.eta is Some and roughly 30s after the fixture's capture time; just assert is_some() */ }
#[test] fn parses_expires() { /* m.expires.is_some() */ }
#[test] fn parses_priority() { /* m.priority == Some(6) */ }
#[test] fn types_args_pass_through_untouched() { /* m.args[0]["dt"]["__type__"] == "datetime"; m.args[0]["s"] == "ünïcødé 🐍" */ }
#[test] fn rejects_non_json_content_type() { /* edit the add fixture: content-type "application/x-python-serialize" → Err(UnsupportedContentType(..)) */ }
#[test] fn rejects_protocol_v1() { /* remove headers.task → Err(UnsupportedProtocol) */ }
#[test] fn large_unicode_args_roundtrip() { /* build an envelope with a 1 MiB "🐍"-repeated string arg; parse; arg equals input */ }
```

- [ ] **Step 2: Run `cargo test -p burmese-core --test golden`.** Expected: FAIL to compile.
- [ ] **Step 3: Implement `parse_envelope`.** Base64-decode `body` when `properties.body_encoding == "base64"`, then parse the body as `[args, kwargs, embed]`.
- [ ] **Step 4: Run the tests.** Expected: PASS.
- [ ] **Step 5: Commit:** `feat(core): parse celery protocol v2 envelopes`.

### Task 5: Task states and result meta (`state.rs`, `result.rs`)

**Files:**
- Create: `crates/burmese-core/src/state.rs`, `crates/burmese-core/src/result.rs`
- Test: append to `crates/burmese-core/tests/golden.rs`

**Interfaces:**
- Produces:

```rust
pub enum TaskState { Pending, Received, Started, Success, Failure, Retry, Revoked }  // as_str(): "PENDING", "SUCCESS", ...
impl TaskState { pub fn as_str(&self) -> &'static str; pub fn is_ready(&self) -> bool /* Success|Failure|Revoked */ }
pub struct ExceptionInfo { pub exc_type: String, pub exc_message: Vec<Value>, pub exc_module: String }
pub struct ResultMeta {
    pub task_id: String, pub status: TaskState, pub result: Value, pub traceback: Option<String>,
    pub children: Vec<Value>, pub date_done: Option<DateTime<Utc>>,
    pub group_id: Option<String>, pub parent_id: Option<String>,
}
impl ResultMeta {
    pub fn success(task_id, result: Value, now) -> Self;
    pub fn failure(task_id, exc: ExceptionInfo, traceback: Option<String>, now) -> Self;
    pub fn retry(task_id, exc: ExceptionInfo, traceback: Option<String>) -> Self;   // date_done None (not a ready state)
    pub fn revoked(task_id, now) -> Self;          // result: {"exc_type":"TaskRevokedError","exc_message":["expired"],"exc_module":"celery.exceptions"}
    pub fn to_json(&self) -> Value;                // key set + date_done format identical to the 5.7 fixture
    pub fn from_json(v: &Value) -> Result<Self, ProtocolError>;
}
```

- Omit `group_id`/`parent_id` from the output when `None` (matching Celery). Follow the fixtures README for the `date_done` format.

- [ ] **Step 1: Write failing tests.**
  - `success_meta_matches_fixture`: build `ResultMeta::success` from the `add` fixture's `task_id` and `date_done`. `to_json()` must equal the `results/add.json` value. Run against 5.7, and against 5.3 unless the README records a format difference; if it does, assert the 5.7 shape and that `from_json` reads the 5.3 file.
  - `failure_meta_matches_fixture`: compares against `results/boom.json`, ignoring the `traceback` text but asserting it is present.
  - `retry_meta_has_no_date_done`.
  - `from_json_roundtrip` over every `results/*.json` file.
- [ ] **Step 2: Run `cargo test -p burmese-core`.** Expected: FAIL.
- [ ] **Step 3: Implement.**
- [ ] **Step 4: Run the tests.** Expected: PASS.
- [ ] **Step 5: Commit:** `feat(core): task states and celery result meta`.

### Task 6: Core abstraction traits and in-memory fakes (`traits.rs`, `memory.rs`)

**Files:**
- Create: `crates/burmese-core/src/traits.rs`, `crates/burmese-core/src/memory.rs` (behind `features = ["testing"]`)
- Test: `#[cfg(test)]` in `memory.rs`

**Interfaces:**
- Produces:

```rust
pub struct DeliveryTag(pub String);
pub struct Delivery { pub tag: DeliveryTag, pub queue: String, pub envelope: Envelope, pub message: TaskMessage }
#[async_trait] pub trait Broker: Send + Sync {
    async fn receive(&self, queues: &[String], timeout: Duration) -> Result<Option<Delivery>, BrokerError>; // records unacked
    async fn ack(&self, tag: &DeliveryTag) -> Result<(), BrokerError>;
    async fn restore(&self, tag: &DeliveryTag) -> Result<(), BrokerError>;   // push back now (warm shutdown), redelivered=true
    async fn restore_visible(&self) -> Result<usize, BrokerError>;           // visibility-timeout sweep
}
pub enum StoreOutcome { Stored, SkippedAlreadySucceeded }
#[async_trait] pub trait ResultBackend: Send + Sync {
    async fn store(&self, meta: &ResultMeta) -> Result<StoreOutcome, BackendError>;  // also notifies waiters
    async fn get(&self, task_id: &str) -> Result<Option<ResultMeta>, BackendError>;
}
pub enum TaskEventKind { Received, Started, Succeeded, Failed, Retried, Revoked }
pub struct TaskEvent {
    pub task_id: String, pub kind: TaskEventKind, pub at: DateTime<Utc>,
    pub name: Option<String>, pub queue: Option<String>, pub worker: Option<String>,
    pub args_repr: Option<String>, pub kwargs_repr: Option<String>, pub retries: Option<u32>,
    pub result_repr: Option<String>, pub exception: Option<ExceptionInfo>, pub traceback: Option<String>,
}
pub struct TaskRecord { pub task_id: String, pub state: TaskState, pub name: Option<String>, pub queue: Option<String>,
    pub worker: Option<String>, pub args_repr: Option<String>, pub kwargs_repr: Option<String>, pub retries: u32,
    pub received_at: Option<DateTime<Utc>>, pub started_at: Option<DateTime<Utc>>, pub finished_at: Option<DateTime<Utc>>,
    pub result_repr: Option<String>, pub exception: Option<ExceptionInfo>, pub traceback: Option<String> }
#[async_trait] pub trait TaskStateStore: Send + Sync {
    async fn record(&self, event: &TaskEvent) -> Result<(), StoreError>;        // merges the event into the record
    async fn get(&self, task_id: &str) -> Result<Option<TaskRecord>, StoreError>;
}
// memory.rs (feature "testing"):
pub struct MemoryBroker; impl MemoryBroker { pub fn new() -> Self; pub fn push(&self, queue: &str, payload: &[u8]); pub fn unacked_count(&self) -> usize; pub fn queue_len(&self, q: &str) -> usize }
pub struct MemoryBackend; pub struct MemoryStateStore;   // implement the traits; MemoryBackend has stored(id) -> Option<ResultMeta>
```

- Merge rules for `record`:
  - `Received` sets `received_at`, name, queue, args/kwargs reprs and retries.
  - `Started` sets `started_at` and worker.
  - Terminal kinds set `finished_at`, result or exception, and traceback.
  - `Retried` sets state `Retry` and sets `retries` to `max(existing, event.retries + 1)` (order-independent; R14).
  - State maps from the kind: `Received → Received`, `Started → Started`, `Succeeded → Success`, `Failed → Failure`, `Retried → Retry`, `Revoked → Revoked`.
  - A later `Received` for the same id (the retry's new message) resets state to `Received` and keeps the history fields.

- [ ] **Step 1: Write failing tests:**
  - `memory_broker_receive_then_ack`: push the add fixture, receive, `unacked_count == 1`, ack, then 0.
  - `memory_backend_never_overwrites_success`.
  - `state_store_merges_lifecycle`: Received → Started → Succeeded gives state Success with all three timestamps set.
  - `state_store_retry_then_received`: Retried then Received gives state Received, `retries == 1`.
- [ ] **Step 2: Run `cargo test -p burmese-core --features testing`.** Expected: FAIL.
- [ ] **Step 3: Implement.** Error enums use `thiserror`; each carries a `String` message.
- [ ] **Step 4: Run the tests.** Expected: PASS.
- [ ] **Step 5: Commit:** `feat(core): broker/result/state-store traits + in-memory fakes`.

### Task 7: Redis broker: consume, unacked bookkeeping, ack, reconnect

**Files:**
- Create: `crates/burmese-redis/src/{lib.rs,keys.rs,broker.rs}`, `crates/burmese-redis/tests/broker.rs`

**Interfaces:**
- Consumes: the `Broker` trait, `parse_envelope`, `Delivery` (Tasks 4 and 6).
- Produces:

```rust
pub struct RedisConfig { pub url: String, pub visibility_timeout: Duration /*3600s*/, pub priority_steps: Vec<u8> /*[0,3,6,9]*/,
                         pub sep: String /*"\x06\x16"*/, pub result_expires: Option<Duration> /*86400s*/, pub record_expires: Duration /*7 days*/ }
pub struct RedisBroker; impl RedisBroker { pub async fn connect(cfg: RedisConfig) -> Result<Self, BrokerError> }  // impl Broker
pub(crate) fn queue_for_priority(queue: &str, pri: u8, cfg: &RedisConfig) -> String; // step 0 → bare name; else "{queue}{sep}{step}"
```

- `receive`:
  - `BRPOP` over every queue's priority keys, in **priority-major** order exactly as kombu's `_brpop_start`: `[q_for_pri(q, p) for p in steps for q in queues]`, i.e. `q0p0, q1p0, q0p3, q1p3, …`. Rotate the queue list after each successful pop (round robin, like kombu's `_queue_cycle`).
  - On a pop, write the unacked record with `ZADD unacked_index <now> <tag>` and `HSET unacked <tag> json([raw_payload, exchange, routing_key])`, where the tag is `properties.delivery_tag`.
  - Parse after recording. If parsing fails: ack (remove the unacked entry), log at `error` with the task id if known, and return `Ok(None)`. A poison message must never loop.
- `ack`: `ZREM unacked_index <tag>` plus `HDEL unacked <tag>`, in one pipeline.
- Keep pop-and-record inside one internal function (`async fn pop_and_record(&self, keys) -> Result<Option<(String /*queue*/, Value /*payload*/)>>`). kombu `main`'s atomic Lua pop can then replace it without touching anything else.
- Use `redis::aio::ConnectionManager` for automatic reconnect. Use a dedicated connection for blocking `BRPOP` so it doesn't block other commands.

- [ ] **Step 1: Write failing integration tests** against `BURMESE_TEST_REDIS_URL` (default db 15; `FLUSHDB` per test; serialize tests with a mutex):
  - `receive_records_unacked_like_kombu`: LPUSH the 5.7 add fixture to `celery` and receive it. `HGET unacked <tag>` parses to `[payload, "", "celery"]`, where `payload` equals the pushed JSON. `ZSCORE unacked_index <tag>` is within 2s of now.
  - `ack_clears_unacked`.
  - `brpop_key_order_matches_kombu`: with queues `[a, b]`, the key list is `[a, b, a\x06\x163, b\x06\x163, a\x06\x166, b\x06\x166, a\x06\x169, b\x06\x169]` (unit test on the key builder).
  - `unacked_value_matches_fixture`: the `HSET` value has the same shape as the captured `unacked.json`: a JSON array whose first element is the payload as a nested object, not a JSON string.
  - `priority_zero_wins`: push the priority-6 fixture to `celery\x06\x166`, then add to `celery`. The first receive returns add.
  - `receive_times_out_with_none`: empty queues with a 1s timeout give `Ok(None)`.
  - `poison_message_is_dropped_not_looped`: LPUSH `"not json"`. Receive gives `Ok(None)`, `HLEN unacked == 0`, and the queue is empty.
  - `reconnects_after_client_kill`: receive once, run `CLIENT KILL TYPE normal` from a separate connection, push again. The next receive (retry up to 5s) returns the message.
- [ ] **Step 2: Run `make up && cargo test -p burmese-redis --test broker`.** Expected: FAIL.
- [ ] **Step 3: Implement.**
- [ ] **Step 4: Run the tests.** Expected: PASS.
- [ ] **Step 5: Commit:** `feat(redis): kombu-compatible consume and ack`.

### Task 8: Redis broker: restore and visibility-timeout sweep

**Files:**
- Create: `crates/burmese-redis/src/restore.rs`, `crates/burmese-redis/tests/restore.rs`

**Interfaces:**
- Produces: the `Broker::restore` and `Broker::restore_visible` implementations for `RedisBroker`.
- Restoring one tag:
  - In a single pipeline: `HGET unacked tag` then `ZREM unacked_index tag` and `HDEL unacked tag`.
  - If the record exists, set `headers.redelivered = true` and `properties.delivery_info.redelivered = true` on the payload.
  - `RPUSH` the payload to `queue_for_priority(routing_key, priority)`. The priority comes from `properties.priority`, mapped to the largest step ≤ value.
  - Only exchange `""` (direct to the queue named by the routing key) is supported in Iteration 1. Any other exchange logs a warning and pushes to the routing-key queue.
- `restore_visible`:
  - Take `SET unacked_mutex <uuid> NX EX 300`. If that fails, return `Ok(0)`.
  - Read `ZREVRANGEBYSCORE unacked_index <now - visibility_timeout> 0 LIMIT 0 10`, restore each tag, then release the mutex with a compare-and-delete Lua script.
  - The worker calls this every 10s (`unacked_restore_interval`; Task 12).

- [ ] **Step 1: Write failing tests:**
  - `stale_unacked_is_restored`: receive the add fixture, then `ZADD unacked_index <now-3601> <tag>`. `restore_visible() == 1`. The queue now holds a payload with `headers.redelivered == true`, and the unacked entries are gone.
  - `fresh_unacked_is_not_restored`.
  - `held_mutex_skips_sweep`: pre-set `unacked_mutex`, then `restore_visible() == 0`.
  - `restore_preserves_priority_list`: a priority-6 message returns to `celery\x06\x166`.
  - `restore_tag_now`: `restore(tag)` pushes back immediately.
  - `interop_with_celery_restore`: a Python helper (subprocess `python -c`) uses kombu's own `Channel.qos.restore_visible()` against a stale entry written by Burmese, and the message reappears in the queue unchanged except for redelivered. Mark it `#[ignore]` unless env `BURMESE_PY` is set; `make test-rust` sets it to the venv python.
- [ ] **Step 2: Run** `cargo test -p burmese-redis --test restore`. Expected: FAIL.
- [ ] **Step 3: Implement.**
- [ ] **Step 4: Run the tests (with `BURMESE_PY` set).** Expected: PASS.
- [ ] **Step 5: Commit:** `feat(redis): unacked restore + visibility timeout sweep`.

### Task 9: Redis result backend and task-state store

**Files:**
- Create: `crates/burmese-redis/src/{backend.rs,state_store.rs}`, `crates/burmese-redis/tests/backend.rs`

**Interfaces:**
- Produces `RedisResultBackend::connect(cfg) -> Result<Self, BackendError>`, implementing `ResultBackend`.
  - `store`: `GET celery-task-meta-<id>`. If the stored status is `SUCCESS`, return `SkippedAlreadySucceeded`.
  - Otherwise, in one pipeline: `SETEX key <result_expires> <json>` (`SET` if `None`), then `PUBLISH key <json>`.
- Produces `RedisStateStore::connect(cfg) -> Result<Self, StoreError>`, implementing `TaskStateStore`.
  - Hash `burmese:task:<id>` holding the `TaskRecord` fields (exception stored as JSON). `EXPIRE` it for `record_expires` on every write.
  - Zset `burmese:tasks` scored by last-update epoch ms. Trim members older than `record_expires` on each write (`ZREMRANGEBYSCORE`).
  - Do the merge in a Lua script, so two workers recording the same id can't interleave a read-modify-write.

- [ ] **Step 1: Write failing tests:**
  - `store_sets_ttl_and_publishes`: subscribe to `celery-task-meta-abc` first, then store a success. The subscriber gets the JSON, and `TTL` is in `(86000, 86400]`.
  - `success_not_overwritten`.
  - `stored_json_matches_fixture_shape`: the stored add result parses equal to the `ResultMeta` used to build it, and its key set equals the 5.7 fixture's key set.
  - `celery_asyncresult_reads_burmese_result`: subprocess `python -c` with the Django app's Celery calls `AsyncResult(id).get(timeout=5)` and returns `5`; a stored failure re-raises `ValueError`. Gated on `BURMESE_PY` like Task 8.
  - `state_store_roundtrip_and_ttl`.
- [ ] **Step 2: Run** `cargo test -p burmese-redis --test backend`. Expected: FAIL.
- [ ] **Step 3: Implement.**
- [ ] **Step 4: Run the tests.** Expected: PASS.
- [ ] **Step 5: Commit:** `feat(redis): celery result backend + burmese task state store`.

### Task 10: Python child runner and kombu-JSON conversion

**Files:**
- Create: `crates/burmese-py/src/convert.rs`, `python/burmese/_app.py`, `python/burmese/_child/{__init__,__main__,runner}.py`, `tests/test_child_runner.py`
- Modify: `crates/burmese-py/src/lib.rs`

**Interfaces:**
- Produces in `burmese._native`:
  - `loads(data: bytes) -> object` and `dumps(obj) -> bytes`. Plain JSON, plus kombu special types both ways:
    - `{"__type__": "datetime" | "date" | "time" | "decimal" | "uuid", "__value__": str}` ↔ `datetime.datetime` / `date` / `time` / `decimal.Decimal` / `uuid.UUID`.
    - Datetimes use `isoformat()`. Before writing, check the exact `__value__` format against the `types` fixture.
  - `dumps` raises `burmese._native.EncodeError(TypeError)` for unsupported objects.
  - `convert.rs` exposes `py_to_value(&Bound<PyAny>) -> PyResult<Value>` and `value_to_py(py, &Value) -> PyResult<PyObject>` for reuse in Task 13.
- Produces `burmese._app.load_app(spec: str) -> celery.Celery`:
  - Uses `celery.app.utils.find_app(spec)`, then `app.set_current()`, `app.loader.import_default_modules()` (this triggers Celery's Django fixup, `django.setup()`), then reads `app.tasks` to finalize.
- Produces `burmese._child.runner.execute(app, job: dict) -> dict`.
  - Job shape (from Rust):

    ```python
    {"id", "task", "args": list, "kwargs": dict,
     "request": {"id", "task", "root_id", "parent_id", "group", "retries", "eta", "expires", "timelimit",
                 "origin", "delivery_info": {"exchange", "routing_key", "priority", "redelivered"},
                 "reply_to", "correlation_id", "hostname",
                 "callbacks", "errbacks", "chain", "chord"}}
    ```

  - Outcome shape: `{"id", "state": "SUCCESS"|"FAILURE"|"RETRY", "result": <value or None>, "exception": {"exc_type","exc_message","exc_module"} | None, "traceback": str | None}`.
  - Behavior:
    1. `task = app.tasks[job["task"]]`.
    2. `task.push_request(args=..., kwargs=..., is_eager=False, called_directly=False, **request)`, and push `task` onto `celery.app.trace` / `celery._state._task_stack` so `current_task` works.
    3. Call `before_start(id, args, kwargs)` and `retval = task.run(*args, **kwargs)`.
    4. On success: `retval` must survive `_native.dumps`. If it doesn't, the state becomes FAILURE with `exc_type="EncodeError"`, `exc_module="kombu.exceptions"`. Call `on_success(retval, id, args, kwargs)`.
    5. `celery.exceptions.Retry` as `r`: state RETRY, exception = `r.exc` (or `r` if `exc` is None), call `on_retry(...)`.
    6. Other exceptions: state FAILURE, call `on_failure(exc, id, args, kwargs, einfo)` with `billiard.einfo.ExceptionInfo()`.
    7. Always call `after_return(state, retval_or_exc, id, args, kwargs, einfo)`, then `pop_request()` and pop the stack.
    8. If a hook raises, log it and leave the outcome alone.
    9. If Django is configured, call `django.db.close_old_connections()` before and after each job. Celery's Django fixup does this through `task_prerun`/`task_postrun`, which approach B doesn't run.
  - `exc_message` is `list(exc.args)`, made JSON-safe with `_native.dumps`, falling back to `[repr(a)]`.
- `execute` must be thread-safe. Celery's request stack and `_task_stack` are thread-local, so concurrent calls on different threads don't see each other's requests. Never stash per-job state on module globals.

- [ ] **Step 1: Write failing tests** in `tests/test_child_runner.py`, calling `execute` in-process with `django_app`:

```python
def test_success(django_app): assert run("sampleapp.tasks.add", [2, 3])["result"] == 5
def test_failure_shape(django_app):
    o = run("sampleapp.tasks.boom", ["kaboom"])
    assert o["state"] == "FAILURE" and o["exception"] == {"exc_type": "ValueError", "exc_message": ["kaboom"], "exc_module": "builtins"} and "Traceback" in o["traceback"]
def test_retry_publishes_and_reports(django_app, redis_client):
    o = run("sampleapp.tasks.retry_then_succeed", [], retries=0)
    assert o["state"] == "RETRY" and redis_client.llen("celery") == 1   # Celery republished
def test_hooks(django_app, redis_client): ...   # hooked → [before_start, on_success, after_return]; boom-style hooked failure → on_failure
def test_unencodable_result(django_app): assert run("sampleapp.tasks.unencodable", [])["exception"]["exc_type"] == "EncodeError"
def test_special_types_roundtrip(): v = {"dt": datetime(2026,1,2,3,4,5,tzinfo=UTC), "d": Decimal("1.50"), "u": UUID(int=1), "s": "ünïcødé 🐍" * 50000}; assert _native.loads(_native.dumps(v)) == v
def test_loads_matches_types_fixture(): # body args of fixtures/celery-5.7/messages/types.json decode to the same Python values celery sent
def test_concurrent_requests_isolated(django_app):  # run whoami(0.3) for two job ids on two threads at once; each outcome's result == [its own id, its retries]
```

  `run(name, args, retries=0)` is a test helper that builds the job dict with a fresh uuid.
- [ ] **Step 2: Run `make dev && uv run pytest tests/test_child_runner.py`.** Expected: FAIL.
- [ ] **Step 3: Implement** `convert.rs` + `loads`/`dumps`, `_app.py`, `runner.py`.
- [ ] **Step 4: Run the tests.** Expected: PASS.
- [ ] **Step 5: Commit:** `feat(py): child task runner with celery request context and hooks`.

### Task 11: Zygote, worker processes and the process pool (`pool.rs`, `ipc.rs`, `sizing.rs`)

**Files:**
- Create: `python/burmese/_child/{__main__,zygote,worker}.py`, `crates/burmese-worker/src/{lib.rs,ipc.rs,pool.rs,config.rs,sizing.rs}`, `crates/burmese-worker/tests/pool.rs`, `tests/test_worker_procs.py`

**Interfaces:**
- Consumes: `load_app`, `execute`, `_native.loads`/`dumps` (Task 10).
- **IPC protocol.** Newline-delimited UTF-8 JSON over one Unix socket that the supervisor listens on, encoded with `_native.dumps`. It never uses stdin or stdout, so task output can't corrupt it. Frames:
  - zygote → supervisor: `{"type": "zygote_hello", "pid", "tasks": [...]}`, `{"type": "forked", "worker_id", "pid"}`, `{"type": "exited", "worker_id", "pid", "exitcode": int | None, "signal": int | None}`.
  - supervisor → zygote: `{"type": "fork", "worker_id", "threads"}`.
  - worker → supervisor: `{"type": "hello", "worker_id", "pid"}`, `{"type": "done", "outcome": {...}, "rss_kib": int}`.
  - supervisor → worker: `{"type": "run", "job": {...}}`, `{"type": "drain"}`.
- **Python entry point** `python -m burmese._child {zygote|worker} --app SPEC --socket PATH [--worker-id N --threads N]`. In both modes, the first statement is `signal.signal(SIGINT, SIG_IGN)`. A terminal's Ctrl-C reaches the whole process group, and only the supervisor decides shutdown.
- **`zygote.py`** (`main(app_spec, socket_path)`), in order:
  1. `load_app`.
  2. If Django is configured, `django.db.connections.close_all()`.
  3. `gc.collect(); gc.freeze()`.
  4. Connect and send `zygote_hello`.
  5. Loop: on `fork`, call `os.fork()`.
     - The parent replies `forked`.
     - The child closes the zygote socket, then runs `worker.serve(app, socket_path, worker_id, threads)` and `os._exit` with its result.
  6. A `SIGCHLD` handler reaps with `waitpid(-1, WNOHANG)` and sends `exited`. The supervisor can't `waitpid` grandchildren, so this is how it learns exit codes.
  7. The zygote exits when its socket hits EOF.
  - The zygote must never start a thread: no logging handlers with threads, and no Redis or DB connections left open.
- **`worker.py`** (`serve(app, socket_path, worker_id, threads) -> int`):
  - Connect and send `hello`.
  - A reader thread decodes frames and submits each `run` to a `ThreadPoolExecutor(threads)`.
  - Each finished job writes `done` under a write lock. `rss_kib` is `resource.getrusage(RUSAGE_SELF).ru_maxrss`, normalized to KiB (macOS reports bytes).
  - On `drain` or EOF: stop accepting, wait for in-flight jobs, return 0.
  - `--start-method spawn` runs `worker` mode directly (`load_app` first) instead of forking from the zygote.
- **Rust:**

```rust
// sizing.rs
pub struct Sizing { pub processes: usize, pub threads: usize, pub concurrency: usize }
pub fn resolve_sizing(c: Option<usize>, processes: Option<usize>, threads: Option<usize>, cpu_limit: Option<f64>, cpus: usize) -> Sizing;
pub fn cgroup_cpu_limit(root: &Path) -> Option<f64>;      // reads <root>/cpu.max "quota period" | "max period"
pub fn cgroup_memory_max(root: &Path) -> Option<u64>;     // reads <root>/memory.max in bytes | "max" → None
pub fn memory_limit_kib(max_memory_per_child: Option<u64>, memory_max: Option<u64>, supervisor_rss_kib: u64, processes: usize) -> Option<u64>;
// config.rs
pub enum StartMethod { Fork, Spawn }
pub struct WorkerConfig { pub app: String, pub python: PathBuf /* sys.executable */, pub cwd: PathBuf, pub sizing: Sizing,
    pub start_method: StartMethod, pub queues: Vec<String>, pub hostname: String /* default "burmese@<host>" */,
    pub redis: burmese_redis::RedisConfig, pub restore_interval: Duration /*10s*/, pub shutdown_timeout: Option<Duration>,
    pub max_memory_per_child_kib: Option<u64>, pub max_tasks_per_child: Option<u64> }
// pool.rs
pub struct Job { pub id: String, pub task: String, pub args: Vec<Value>, pub kwargs: Map<String, Value>, pub request: Value }
pub enum OutcomeState { Success, Failure, Retry }
pub struct Outcome { pub id: String, pub state: OutcomeState, pub result: Value, pub exception: Option<ExceptionInfo>, pub traceback: Option<String> }
#[async_trait] pub trait Executor: Send + Sync {
    fn registered(&self) -> &HashSet<String>;        // from zygote_hello
    async fn acquire(&self) -> Box<dyn Slot>;        // waits until in-flight < concurrency and some accepting worker has a free thread
}
#[async_trait] pub trait Slot: Send { async fn run(self: Box<Self>, job: Job) -> Outcome; }
pub struct ProcessPool; impl ProcessPool { pub async fn start(cfg: &WorkerConfig) -> Result<Self, PoolError>; pub async fn shutdown(&self, timeout: Option<Duration>) } // impl Executor
```

- **Sizing rules:**
  - `processes = processes.or(ceil(cpu_limit)).unwrap_or(cpus)`, capped at `c` when `c` is given.
  - `threads = threads.or(c.map(|c| ceil(c / processes))).unwrap_or(8)`.
  - `concurrency = c.unwrap_or(processes * threads)`, capped at `processes * threads`.
- **`memory_limit_kib`** returns the explicit value if set. Otherwise, when `memory_max` is set, it returns `(0.8 × memory_max/1024 − supervisor_rss_kib) / processes`, else `None`.
- **Pool behavior:**
  - `acquire` picks the accepting worker with the most free threads.
  - **Drain** a worker when a `done` frame's `rss_kib` exceeds the memory limit, or when the worker's completed-job count reaches `max_tasks_per_child`. Mark it non-accepting, send `drain`, and when `exited` arrives, send `fork` for a replacement with the same `worker_id`. Drained workers finish their in-flight jobs normally.
  - **Crash:** when a worker's socket hits EOF while jobs are still in flight, every in-flight job on it returns `Failure` with `ExceptionInfo{exc_type: "WorkerLostError", exc_message: ["Worker exited prematurely: exitcode N."], exc_module: "billiard.exceptions"}`. N comes from the zygote's `exited` frame, waiting up to 1s for it. The pool then forks a replacement.
  - If the zygote itself dies, `start` a new one, then fork replacements.
  - `start` fails, naming the import error and the last stderr lines, if the zygote exits before `zygote_hello`.
  - Use `tokio::process` and `tokio::net::UnixListener`.

- [ ] **Step 1: Write failing tests.**
  - Rust unit tests in `sizing.rs`:
    - `defaults_from_cpu_limit`: (None, None, None, Some(2.0), 8) gives 2×8, c=16.
    - `c_splits_across_processes`: (Some(16), None, None, None, 4) gives 4×4, c=16.
    - `c_not_divisible`: (Some(5), None, None, Some(2.0), 8) gives 2×3, c=5.
    - `processes_capped_by_c`: (Some(2), Some(4), None, …) gives processes 2.
    - `cgroup_parsing`: tmp files `"200000 100000"` give 2.0, `"max 100000"` gives None, `"536870912"` gives 512 MiB, `"max"` gives None.
    - `memory_limit_formula`: explicit wins; (None, Some(1 GiB), 50_000, 2) gives `(838_860 − 50_000) / 2`.
  - Python tests in `tests/test_worker_procs.py`. They drive the zygote with a minimal in-test socket server written in Python:
    - `test_workers_are_forked_from_zygote`: fork 2 workers; each worker's `psutil.Process(pid).ppid()` equals the zygote pid.
    - `test_threads_run_concurrently_in_one_worker`: threads=4; four `sleep_for(1)` jobs complete in under 1.8s.
    - `test_concurrent_bound_requests_isolated`: threads=2; `whoami(0.5)` for ids A and B at once return `[A, 0]` and `[B, 0]`.
    - `test_drain_finishes_in_flight`: run `sleep_for(1)`, send `drain` immediately; the job completes, then `exited` with exitcode 0.
    - `test_print_heavy_task`: `noisy` returns `"quiet"`, and protocol frames stay intact.
    - `test_zygote_ignores_sigint`.
  - Rust integration tests in `crates/burmese-worker/tests/pool.rs`, gated on `BURMESE_PY`, cwd `testapps/django_app`, app `proj`:
    - `pool_starts_and_reports_tasks`.
    - `runs_job`: add(2,3) gives 5.
    - `worker_death_fails_all_in_flight_and_recovers`: processes=1, threads=2. Run `sleep_for(2)` and `die` together; both outcomes are `WorkerLostError`, and a following add(1,1) succeeds.
    - `memory_guard_drains_and_reforks`: processes=1, threads=1, `max_memory_per_child_kib = baseline + 50 MiB`. Run `hog(100)`, which succeeds, and record the worker pid. The next job runs on a new pid.
    - `max_tasks_per_child_reforks`: `max_tasks_per_child = 2`; the third job runs on a new pid.
    - `spawn_start_method_works`: `StartMethod::Spawn` runs add.
    - `bad_app_fails_start`.
- [ ] **Step 2: Run** `uv run pytest tests/test_worker_procs.py` and `cargo test -p burmese-worker`. Expected: FAIL.
- [ ] **Step 3: Implement** the Python zygote and worker, then `sizing.rs`, `ipc.rs` and `pool.rs`.
- [ ] **Step 4: Run both test sets.** Expected: PASS.
- [ ] **Step 5: Commit:** `feat(worker): zygote-forked M×N process/thread pool with memory guard`.

### Task 12: Consumer loop: ETA, expires, dispatch, ack, record, store (`consumer.rs`)

**Files:**
- Create: `crates/burmese-worker/src/consumer.rs`
- Test: `#[cfg(test)]` in `consumer.rs`, using `burmese-core` `testing` fakes and a `FakeExecutor`

**Interfaces:**
- Consumes: `Broker`, `ResultBackend`, `TaskStateStore` (Task 6); `Executor`, `Job`, `Outcome` (Task 11).
- Produces:

```rust
pub struct Consumer { /* Arc<dyn Broker>, Arc<dyn ResultBackend>, Arc<dyn TaskStateStore>, Arc<dyn Executor>, cfg */ }
impl Consumer { pub fn new(...) -> Self; pub async fn run(&self, shutdown: CancellationToken) -> Result<(), WorkerError> }
pub fn build_job(d: &Delivery, hostname: &str) -> Job;    // request = the Task 10 request shape built from TaskMessage
```

- Per delivery, in order:
  1. Record `Received` with name, queue, `argsrepr`/`kwargsrepr` (from the headers, else JSON-truncated to 200 chars) and retries.
  2. If the task name isn't in `executor.registered()`: log at `error` "Received unregistered task of type X", ack, store `ResultMeta::failure` with `ExceptionInfo{exc_type: "NotRegistered", exc_message: [name], exc_module: "celery.exceptions"}`, record `Failed`, and stop. This matches Celery 5.7's `on_unknown_task` (reject, then `mark_as_failure(NotRegistered(name))`).
  3. If `expires` is in the past: ack, store `ResultMeta::revoked`, record `Revoked`, and stop.
  4. If `eta` is in the future: hold it in memory on a tokio timer and leave it unacked. When the timer fires, re-check `expires` and continue.
  5. If `embed.has_workflow()`: log at `warn` "task X carries callbacks/chain/chord; workflows are not supported until iteration 6 and will not be followed".
  6. `acquire()` a slot, **ack**, record `Started` (worker = hostname), and run.
  7. Map the outcome:
     - Success: `ResultMeta::success` + `Succeeded`.
     - Failure: `ResultMeta::failure` + `Failed`.
     - Retry: `ResultMeta::retry` + `Retried`.
     - Respect `message.ignore_result` (store no result, still record).
- Run up to `concurrency` jobs at once. Don't `receive` while no slot is free and nothing is due, so no extra messages are taken.
- Every `restore_interval`, call `broker.restore_visible()` (log errors, continue).
- On `shutdown` cancel:
  - Stop receiving.
  - `broker.restore(tag)` every ETA-held delivery.
  - Wait for running jobs (up to `shutdown_timeout`, default unlimited), then return.
- Broker errors: log, back off 1s, retry. Never exit the loop on transient errors.

- [ ] **Step 1: Write failing tests** with `MemoryBroker`, `MemoryBackend`, `MemoryStateStore` and a `FakeExecutor` (with its own `FakeSlot: Slot`) that returns scripted outcomes:
  - `success_path_acks_records_and_stores`: unacked 0, stored SUCCESS 5, record state Success with started_at set.
  - `failure_path_stores_failure`.
  - `retry_path_stores_retry_state`.
  - `unregistered_task_acked_and_fails_not_registered`.
  - `expired_task_is_revoked_without_running`: FakeExecutor run count 0.
  - `eta_task_held_then_run`: eta = now + 300ms. It isn't acked before the eta, then runs; use `tokio::time::pause` / `advance`.
  - `shutdown_restores_eta_held`: eta = now + 1h, then cancel. `MemoryBroker.queue_len("celery") == 1`, unacked 0.
  - `ignore_result_skips_store`.
  - `backpressure_takes_no_extra_messages`: concurrency 1, a blocking fake job, 3 messages queued. While blocked, `queue_len == 2` and `unacked_count == 0` (the running message was acked when it started).
- [ ] **Step 2: Run** `cargo test -p burmese-worker consumer`. Expected: FAIL.
- [ ] **Step 3: Implement.**
- [ ] **Step 4: Run the tests.** Expected: PASS.
- [ ] **Step 5: Commit:** `feat(worker): consumer loop with eta, expires, ack, results and state records`.

### Task 13: `burmese -A proj worker` CLI, run wiring and signals

**Files:**
- Create: `crates/burmese-worker/src/run.rs`, `python/burmese/cli.py`, `python/burmese/__main__.py`
- Modify: `crates/burmese-py/src/lib.rs` (add `run_worker`), `tests/workers.py` (`start_burmese_worker`)

**Interfaces:**
- Consumes: `load_app` (Task 10), `WorkerConfig` / `resolve_sizing` / `ProcessPool` / `Consumer` (Tasks 11–12), and the Redis types (Tasks 7–9).
- Produces `burmese_worker::run(cfg: WorkerConfig) -> Result<(), WorkerError>`:
  - Builds the tokio runtime, connects the broker/backend/store, starts the pool, and runs the consumer.
  - The first SIGINT/SIGTERM does a warm shutdown. A second one aborts: kill the zygote and workers, leaving unacked messages for the visibility sweep.
- Produces `_native.run_worker(config: dict) -> None`, called with the GIL released (`py.allow_threads`). It raises `RuntimeError` on failure.
- Produces the `burmese` CLI (argparse):
  - `burmese -A APP worker [-Q q1,q2] [-c N] [--processes M] [--threads N] [--start-method fork|spawn] [-n NAME] [-l LEVEL]`.
  - Sizing goes through `resolve_sizing` (Task 11); `-c` falls back to `app.conf.worker_concurrency` when set. `-Q` defaults to `app.conf.task_default_queue`. `--start-method` defaults to `fork`. `-l` defaults to `info` (maps to a tracing `EnvFilter`).
  - Reads `broker_url`, `result_backend`, `broker_transport_options["visibility_timeout"]`, `result_expires`, `worker_max_memory_per_child` and `worker_max_tasks_per_child` from `load_app(APP).conf`. The launcher process loads the app only to read config and never runs tasks.
  - Exits with a clear error if either URL isn't `redis://` or `rediss://`, e.g. "Burmese supports only Redis brokers; got amqp://…".
  - The worker banner logs the hostname, queues, processes × threads (concurrency), the memory limit per process (or "none"), the start method and the registered task count.

- [ ] **Step 1: Write failing tests** in `tests/test_cli.py`:
  - `test_rejects_non_redis_broker`: env override `BURMESE_TEST_REDIS_URL=amqp://x` and a non-zero exit with "only Redis" in stderr.
  - `test_sizing_flags`: `--processes 2 --threads 3` puts "2 × 3" in the banner, and `psutil` shows 2 worker processes under the zygote.
  - `test_worker_starts_and_runs_add`: `start_burmese_worker()`, then `add.delay(2,3).get(timeout=15) == 5`.
  - `test_ctrl_c_lets_running_task_finish`: start `sleep_for(3)`. Once it's running, `os.killpg(proc.pid, SIGINT)` (start the worker with `start_new_session=True`). The task still completes with SUCCESS, and the worker exits 0.
  - `test_sigterm_warm_shutdown_requeues_eta`: send `add.apply_async((1,1), countdown=3600)`, wait until `HLEN unacked == 1`, SIGTERM, process exits 0 within 10s. Then `LLEN celery == 1` and `HLEN unacked == 0`.
- [ ] **Step 2: Run** `uv run pytest tests/test_cli.py`. Expected: FAIL.
- [ ] **Step 3: Implement.**
- [ ] **Step 4: Run the tests.** Expected: PASS.
- [ ] **Step 5: Commit:** `feat: burmese worker CLI`.

### Task 14: End-to-end interop suite and Celery version matrix

**Files:**
- Create: `tests/test_e2e_interop.py`
- Modify: `tests/test_celery_baseline.py` (parametrize the worker kind), `Makefile` (`test-matrix`), `CLAUDE.md`

**Interfaces:**
- Consumes: everything above.
- `tests/test_celery_baseline.py`: parametrize the worker fixture over `["celery", "burmese"]`, so every baseline test from Task 2 runs against both workers unchanged.
- `make test-matrix`: runs `make test` twice, with `celery==5.3.6` and with the latest `celery>=5.7,<5.8` installed in the uv env.

- [ ] **Step 1: Write failing tests** in `tests/test_e2e_interop.py`, each against a Burmese worker:
  - `test_types_roundtrip`: `echo.delay(<the types fixture value + 1 MiB unicode string>).get() == value`.
  - `test_noisy_task_does_not_break_ipc`: `noisy.delay().get(timeout=15) == "quiet"`, then `add` still works.
  - `test_dashboard_records_lifecycle`: after `retry_then_succeed` completes, `HGETALL burmese:task:<id>` has state `SUCCESS` and retries `2`.
  - `test_mixed_fleet_exactly_once`: start one Celery worker and one Burmese worker (each `-c 2`). Send 200 `add(i, i)`; every `.get()` returns `2*i`. Each task ran exactly once: the result keys plus `burmese:task:*` records cover all 200, and the Celery worker's log or the hooks counter shows no duplicates. Use `hooked` with `RPUSH` counts and assert each id has exactly one `before_start`.
  - `test_memory_vs_celery` (Linux only; skip elsewhere, since PSS needs Linux): start `celery worker -c 16`, put 16 `sleep_for(3)` in flight, and sum `psutil` PSS over the worker's process tree. Repeat with `burmese worker -c 16` (default processes, so 2 × 8 on a 2-CPU limit; pass `--processes 2` for a stable result). Assert the Burmese total is under 0.5 × Celery's, and print both numbers.
  - `test_restore_after_burmese_crash`: SIGKILL a Burmese worker while it holds an ETA (countdown 2s) message, then rewrite its `unacked_index` score to `now-3601`. A newly started Burmese worker, or a Celery worker (parametrize both), runs it.
- [ ] **Step 2: Run** `uv run pytest tests/test_e2e_interop.py`. Expected: the new tests fail only where bugs remain. Fix them in the owning crate, adding a unit test there first.
- [ ] **Step 3: Run `make test-matrix`.** Expected: all pass on both Celery versions.
- [ ] **Step 4: Update `CLAUDE.md`.**
  - "Current state": the worker MVP exists, how to run it (`make dev`, then `cd testapps/django_app && burmese -A proj worker`), and the test layout.
  - Add `make test-matrix` and `make fixtures` to Commands.
- [ ] **Step 5: Commit:** `test: end-to-end celery interop suite + version matrix`.
