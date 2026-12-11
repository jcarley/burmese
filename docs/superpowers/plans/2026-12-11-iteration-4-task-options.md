# Iteration 4: Task Options and Reliability Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Burmese honors Celery's per-task delivery options (`acks_late`, `reject_on_worker_lost`, `acks_on_failure_or_timeout` / `acks_on_failure` / `acks_on_timeout`, `ignore_result`, `store_errors_even_if_ignored`, `track_started`), soft and hard time limits, `rate_limit`, task-raised `Reject`/`Ignore`, and SIGQUIT cold shutdown, each checked against the same task under real Celery.

**Architecture:** The zygote (or a spawned worker) resolves each task's options from the Celery task object and sends them to the supervisor in its hello, so the supervisor still never imports the app. The consumer uses them to decide when to ack, requeue, store and rate-limit. The pool owns the hard time limit (a timer per job; SIGKILL the process). The Python child owns the soft limit (an async exception in the task's thread, or SIGALRM when the job runs on the main thread at `--threads 1`).

**Tech Stack:** Rust (tokio, serde, redis-rs) in `burmese-core` / `burmese-redis` / `burmese-worker`; Python child (`burmese._child`); pytest e2e against real Celery 5.3 and 5.7.

**Spec:** `docs/superpowers/specs/2026-12-09-burmese-roadmap-design.md`, section "Iteration 4: Task options and reliability" (and "Execution model" → Killing).

## Global Constraints

- Only `burmese-redis` uses the `redis` crate or names Redis keys.
- Every trait change also updates the in-memory fakes (`burmese-core/src/memory.rs`, consumer test fakes in `consumer.rs`).
- The supervisor (`_supervise`, Rust) never imports the app; task options travel over the IPC hello.
- Wire target is Celery/kombu 5.7.x; installed Celery 5.3+ must work (`make test-matrix`). Read 5.5+-only task attributes with `getattr(..., None)` fallbacks.
- `docs/operations.md` and CLAUDE.md "Current state" are updated for every behavior change (Task 9).
- `make lint` (fmt + clippy `-D warnings`) stays clean.

## Decisions

Settled with the user in step 3 ("all recommended"):

1. **Soft time limit.** With more than one thread per process, `SoftTimeLimitExceeded` is raised in the task's thread by `PyThreadState_SetAsyncExc`. It lands only when the thread runs Python bytecode, so a task blocked in `time.sleep`/`recv` gets it when the call returns, and the hard limit is the backstop. With `--threads 1` the job runs on the worker process's main thread and the soft limit is delivered by SIGALRM, as Celery prefork's signal does, so it interrupts blocking calls. (Verified: an async exception does not interrupt `time.sleep(5)` or a blocked `recv`.)
2. **Prefetch.** Keep "the free slot is the prefetch" (no reserved messages beyond free slots). That is Celery's `worker_disable_prefetch=True`. Accept `worker_prefetch_multiplier` and `worker_disable_prefetch` without error or warning; document the difference. Reason: Celery's default 4×c reservation strands reserved messages behind long tasks and, after a crash, behind the 1 h visibility timeout.
3. **Rate-limited messages.** Held in memory, unacked, like ETA messages, in the same hold map. At most `concurrency` of them are held at once; while that many are held, the consumer stops receiving until one is dispatched. Token bucket as kombu's (`capacity=1`), per task name, per worker.
4. **Hard time limit.** Follow Celery 5.7's `Request.on_failure` exactly. The timed-out job fails with `TimeLimitExceeded(<hard>)`; with `acks_late` it is requeued unless `acks_on_timeout`. Other jobs in the killed process fail with `WorkerLostError`; requeued only with `acks_late` + `reject_on_worker_lost`, else acked (`acks_on_failure` true) or rejected without requeue (= ack on Redis) and the failure stored. Hooks (`on_failure`, `after_return`) do **not** run for a hard timeout (Celery runs them in its main process; Burmese's supervisor doesn't hold the app). Documented.
5. **Cold shutdown.** SIGQUIT is an immediate cold shutdown. The second SIGINT/SIGTERM stays cold. On cold, running `acks_late` jobs' messages are restored to their queue at once (no result stored). Early-acked jobs keep storing `WorkerLostError` (not 5.7's RETRY "cancelled by Celery": the message is gone, nothing would retry it).
6. **Celery 5.5+ settings.** Read `acks_on_failure`/`acks_on_timeout` when present, else `acks_on_failure_or_timeout` (5.3). `worker_disable_prefetch` is accepted (already Burmese's behavior). `retry_on_worker_lost` (task option), `worker_soft_shutdown_timeout` (non-zero) and `worker_eta_task_limit` (set) join the startup "Burmese ignores these" warning.
7. **`Reject` and `Ignore` raised by a task.** `Ignore`: ack, store nothing. `Reject(requeue=True)`: requeue under `acks_late` (back of the queue, as kombu's `reject(requeue=True)`); for an early-acked task nothing more happens. `Reject(requeue=False)`: ack and store FAILURE (Celery 5.7; 5.3 stores nothing, so that baseline test is skipped below 5.7).

Facts from the code (not questions): time limits come from the message header `timelimit = [hard, soft]`, each falling back to the task's `time_limit`/`soft_time_limit` (`hard or task.time_limit`); results are skipped when the header's **or** the task's `ignore_result` is set, except failures when `store_errors_even_if_ignored`; `track_started` stores `STARTED` with result `{"pid": <child pid>, "hostname": <worker>}` unless results are ignored; `worker_disable_rate_limits` turns rate limits off; kombu's `reject(requeue=True)` pushes to the **back** of the queue (`LPUSH`, `leftmost=True`) with `redelivered` set, while `restore` pushes to the front (`RPUSH`).

Known limit (documented, not built): a task that raises `Ignore`, or is requeued, keeps its STARTED dashboard record until it is redelivered; there is no dashboard event for "ignored".

## Done-when map

| Done when (each option behaves as Celery documents, vs. the same task under real Celery) | Task | Test |
| --- | --- | --- |
| `acks_late` + `reject_on_worker_lost` redelivers after the process dies | 3 | baseline `test_acks_late_reject_on_worker_lost_redelivers` |
| `acks_late` without it: `WorkerLostError`, not redelivered | 3 | baseline `test_acks_late_worker_lost_is_not_redelivered` |
| `ignore_result` (task attr), `store_errors_even_if_ignored` | 3 | baseline `test_ignore_result_task_option`, `test_store_errors_even_if_ignored` |
| `track_started` → STARTED with pid/hostname | 3 | baseline `test_track_started` |
| `Reject` / `Ignore` | 4 | baseline `test_ignore_stores_nothing`, `test_reject_requeue_acks_late`, `test_reject_no_requeue_fails` |
| hard `time_limit` → `TimeLimitExceeded`, worker keeps serving | 5 | baseline `test_hard_time_limit` |
| hard limit siblings → `WorkerLostError` | 5 | Burmese-only `test_hard_limit_sibling_worker_lost` (Celery prefork has no siblings) + `pool.rs` |
| `acks_on_timeout=False` requeues a timed-out `acks_late` task | 3 + 5 | consumer unit `acks_late_timeout_requeues_unless_acks_on_timeout` |
| `soft_time_limit` → `SoftTimeLimitExceeded` | 6 | baseline `test_soft_time_limit_interrupts_sleep` (runs at `-c 2` → `--threads 1` path); Burmese-only `test_soft_time_limit_threads` |
| `rate_limit` | 7 | baseline `test_rate_limit_spaces_runs` |
| cold shutdown (SIGQUIT) requeues `acks_late` work | 8 | Burmese-only `test_sigquit_cold_requeues_acks_late` |
| config keys accepted / warned | 9 | `test_cli.py` |

## Review Focus

1. **A late soft-limit exception hitting the thread's next job.** The timer fires as the job finishes: the pending async exception must be cleared before the thread takes another job (Task 6 test `test_soft_limit_does_not_leak_into_next_job`).
2. **A hard limit firing after the job finished.** The timer must not kill a process whose job already completed (Task 5 test `hard_limit_timer_is_disarmed_by_done`).
3. **Requeue of a message that is no longer unacked** (the visibility sweep already restored it): `requeue` must be a no-op, not an error or a duplicate (Task 2 test `requeue_of_unknown_tag_is_noop`).
4. **ETA message for a rate-limited task:** when due it must still go through the bucket (Task 7 test `eta_message_respects_rate_limit`).
5. **Cold shutdown with a mix of early-acked and `acks_late` jobs:** only `acks_late` ones are restored; the others store `WorkerLostError` (Task 8 test `cold_restores_only_acks_late`).

---

### Task 1: Task options from the app to the supervisor

**Files:**
- Modify: `python/burmese/_app.py` (add `task_options`)
- Modify: `python/burmese/_child/zygote.py:34,51`, `python/burmese/_child/__main__.py` (spawn path's `tasks`), `python/burmese/_child/worker.py` (`serve(..., tasks=...)` hello)
- Create: `crates/burmese-worker/src/options.rs`; modify `lib.rs`
- Modify: `crates/burmese-worker/src/ipc.rs` (`ZygoteHello`, `Hello` gain `options`), `crates/burmese-worker/src/pool.rs` (`Executor::options`, `State.options`)
- Modify: consumer test fakes in `crates/burmese-worker/src/consumer.rs`
- Test: `tests/test_child_runner.py`, `ipc.rs` unit tests, `crates/burmese-worker/tests/pool.rs`

**Interfaces:**
- Produces (Python): `burmese._app.task_options(app) -> dict[str, dict]` keyed by task name; each value has exactly the keys of `TaskOptions` below, plus the existing hello `tasks` list stays.
- Produces (Rust, `burmese_worker::options`):
  ```rust
  #[derive(Debug, Clone, PartialEq, Deserialize)]
  #[serde(default)]
  pub struct TaskOptions {
      pub acks_late: bool,
      pub reject_on_worker_lost: bool,
      pub acks_on_failure: bool,   // default true
      pub acks_on_timeout: bool,   // default true
      pub ignore_result: bool,
      pub store_errors_even_if_ignored: bool,
      pub track_started: bool,
      pub time_limit: Option<f64>,       // seconds
      pub soft_time_limit: Option<f64>,  // seconds
      pub rate_limit: Option<f64>,       // tokens per second; None = unlimited
  }
  impl Default for TaskOptions { /* acks_on_* true, rest false/None */ }
  ```
- Produces: `Executor::options(&self, task: &str) -> TaskOptions` (default for unknown names). `ProcessPool` fills a `HashMap<String, TaskOptions>` from the first hello that carries options, as it does `registered`.

- [ ] **Step 1: Failing Python test** in `tests/test_child_runner.py`:

```python
def test_task_options_resolves_celery_attributes(django_app):
    from burmese._app import task_options
    opts = task_options(django_app)
    add = opts["sampleapp.tasks.add"]
    assert add == {"acks_late": False, "reject_on_worker_lost": False, "acks_on_failure": True,
                   "acks_on_timeout": True, "ignore_result": False,
                   "store_errors_even_if_ignored": False, "track_started": False,
                   "time_limit": None, "soft_time_limit": None, "rate_limit": None}
    assert opts["sampleapp.tasks.rate_limited"]["rate_limit"] == 1.0   # "60/m", added in Task 7's tasks; add the task now
    assert opts["sampleapp.tasks.late_dies_once"]["acks_late"] is True  # added now too
```

Add the two sample tasks now (bodies as in Tasks 3 and 7) so this test has fixtures.

- [ ] **Step 2: Run** `uv run pytest tests/test_child_runner.py -k task_options -v`. Expected: FAIL (`ImportError: task_options`).

- [ ] **Step 3: Implement `task_options(app)`** in `_app.py`, over `app.tasks` (including `celery.*`). Rules:
  - `acks_on_failure` / `acks_on_timeout`: `getattr(t, name, None)`; if `None`, `t.acks_on_failure_or_timeout`; if that is `None`, `True`.
  - `rate_limit`: `celery.utils.time.rate(t.rate_limit)` (per second; `0` → `None`), and `None` when `app.conf.worker_disable_rate_limits`.
  - booleans via `bool(...)`; time limits `float` or `None`.
  
  The zygote hello and a spawned worker's hello add `"options": task_options(app)`.

- [ ] **Step 4: Rust.** `ipc.rs`: `ZygoteHello` and `Hello` get `#[serde(default)] options: Option<HashMap<String, TaskOptions>>`. Unit test `hello_options_parse` (an option map round-trips, a missing map gives `None`, a missing field inside gives its default). `pool.rs`: store it beside `tasks`; `Executor::options`. Consumer fakes: `FakeExecutor` gets `options: HashMap<String, TaskOptions>` (empty by default) and implements `options`.

- [ ] **Step 5: Pool integration test** in `crates/burmese-worker/tests/pool.rs`: `pool_exposes_task_options` (start the pool on the sample app as the existing tests do; `pool.options("sampleapp.tasks.late_dies_once").acks_late == true`; `pool.options("nope") == TaskOptions::default()`), for both start methods.

- [ ] **Step 6: Run** `make test-rust` and `uv run pytest tests/test_child_runner.py`. Expected: PASS.

- [ ] **Step 7: Commit** `feat(worker): send per-task options from the app to the supervisor`.

---

### Task 2: `Broker::requeue` (kombu `reject(requeue=True)`)

**Files:**
- Modify: `crates/burmese-core/src/traits.rs` (trait), `crates/burmese-core/src/memory.rs` (fake)
- Modify: `crates/burmese-redis/src/restore.rs` (`restore_by_tag` gains `leftmost: bool`; callers pass `false`), `crates/burmese-redis/src/broker.rs`
- Test: `crates/burmese-redis/tests/broker.rs`, memory unit test

**Interfaces:**
- Produces: `async fn requeue(&self, tag: &DeliveryTag) -> Result<(), BrokerError>` on `Broker`: remove from unacked and push to the **back** of its queue (`LPUSH`, consumed last) with `redelivered` set; unknown tag is `Ok(())`. `MemoryBroker::requeue` pushes to the back of its `VecDeque` (the side `receive` takes last).

- [ ] **Step 1: Failing Redis test** `requeue_goes_to_the_back_and_is_redelivered`: publish A then B, receive A, `requeue(A)`; receiving twice yields B then A; A's `delivery_info.redelivered == true`; `unacked` no longer has A's tag. And `requeue_of_unknown_tag_is_noop`: `requeue` of a tag not in `unacked` returns `Ok` and pushes nothing.
- [ ] **Step 2: Run** `cargo test -p burmese-redis --test broker requeue`. Expected: compile failure (no method).
- [ ] **Step 3: Implement**: `leftmost` chooses `lpush` vs `rpush` in `restore_by_tag`; `RedisBroker::requeue` is `restore` with `leftmost = true`. Memory fake plus the unit test `memory_requeue_to_back`.
- [ ] **Step 4: Run** `cargo test -p burmese-redis -p burmese-core`. Expected: PASS.
- [ ] **Step 5: Commit** `feat(broker): requeue to the back of the queue, as kombu's reject(requeue=True)`.

---

### Task 3: Ack policy, `ignore_result`, `track_started`

**Files:**
- Modify: `crates/burmese-worker/src/consumer.rs` (`dispatch`, `finish`, new `settle`), `crates/burmese-worker/src/pool.rs` (`Slot::pid`)
- Modify: `crates/burmese-core/src/result.rs` (`ResultMeta::started`)
- Modify: `testapps/django_app/sampleapp/tasks.py`, `tests/test_celery_baseline.py`
- Test: consumer unit tests; baseline tests

**Interfaces:**
- Consumes: `Executor::options` (Task 1), `Broker::requeue` (Task 2).
- Produces:
  - `ResultMeta::started(task_id: String, pid: Option<u32>, hostname: &str) -> ResultMeta`: state STARTED, result `{"pid": pid, "hostname": hostname}`, `date_done` `None`.
  - `Slot::pid(&self) -> Option<u32>` with default `None`. `PoolSlot` returns the pid of the connection it reserved.
  - The consumer's settle rule (Celery 5.7 `Request.on_failure` / `on_success` / `on_retry`), as a pure fn so it's unit-tested alone:
    ```rust
    enum Settle { Ack, Requeue }
    fn settle(opts: &TaskOptions, o: &Outcome) -> Settle
    ```
    `Requeue` iff `acks_late` and the outcome is a Failure with (`exc_type == "WorkerLostError"` && `reject_on_worker_lost`) or (`exc_type == "TimeLimitExceeded"` && `!acks_on_timeout`). Everything else is `Ack` (including `acks_on_failure == false`: Celery's `reject(requeue=False)` is an ack on Redis).
- Behavior:
  - Not `acks_late`: ack before running (today).
  - `acks_late`: ack (or requeue) after the result is stored. On `Requeue`: no result stored, no Failed event, log at warning `"task {name}[{id}] requeued ({exc_type})"`.
  - Store the result unless (`msg.ignore_result || opts.ignore_result`), except a Failure when `opts.store_errors_even_if_ignored`.
  - `track_started && !ignored` → `backend.store(ResultMeta::started(...))` right after recording `Started`.

- [ ] **Step 1: Failing consumer unit tests** (MemoryBroker/MemoryBackend fakes, `FakeExecutor.options`):
  - `settle_table`: the pure-fn cases above, including `acks_late_timeout_requeues_unless_acks_on_timeout`.
  - `acks_late_acks_after_the_outcome`: with a gate holding the job, the message is still in the broker's unacked while running; after release it's acked.
  - `acks_late_worker_lost_requeues_with_reject_on_worker_lost`: script returns a WorkerLostError failure → the message is back in the queue, no result stored.
  - `task_ignore_result_skips_store` / `store_errors_even_if_ignored_stores_failure`.
  - `track_started_stores_started_meta`: while gated, backend has STARTED with `result.hostname == "burmese@test"`.
- [ ] **Step 2: Run** `cargo test -p burmese-worker consumer`. Expected: FAIL / compile errors.
- [ ] **Step 3: Implement** as specified.
- [ ] **Step 4: Sample tasks** in `sampleapp/tasks.py`, keyed by a Redis counter like `HookedTask` does (`testapp:attempts:<task_id>`):
  - `late_dies_once` (`acks_late=True, reject_on_worker_lost=True`, `bind=True`): first attempt `os._exit(1)`, second returns `"survived"`.
  - `late_dies` (`acks_late=True`, `bind=True`): increments the counter, `os._exit(1)`.
  - `ignored` (`ignore_result=True`), returns 1; `ignored_boom` (`ignore_result=True, store_errors_even_if_ignored=True`) raises `ValueError("stored")`.
  - `tracked` (`track_started=True`): `time.sleep(seconds)`.
- [ ] **Step 5: Baseline tests** (`test_celery_baseline.py`, both workers):
  - `test_acks_late_reject_on_worker_lost_redelivers`: `.get(timeout=30) == "survived"`; counter == 2.
  - `test_acks_late_worker_lost_is_not_redelivered`: `get` raises `WorkerLostError`; after 3 s the counter is still 1.
  - `test_ignore_result_task_option`: `ignored` writes `testapp:ran:<id>` before returning; `wait_for` that key, sleep 1 s; `AsyncResult.state == "PENDING"` and no `celery-task-meta-<id>` key.
  - `test_store_errors_even_if_ignored`: `get` raises `ValueError("stored")`.
  - `test_track_started`: `tracked.delay(3)`; `wait_for(state == "STARTED")`; `"@" in r.info["hostname"]` (`celery@…` / `burmese@…`) and `r.info["pid"]` is an int.
- [ ] **Step 6: Run** `uv run pytest tests/test_celery_baseline.py -k "acks_late or ignore or store_errors or track_started" -v` and `cargo test -p burmese-worker`. Expected: PASS on both workers.
- [ ] **Step 7: Commit** `feat(worker): acks_late, reject_on_worker_lost, ignore_result and track_started`.

---

### Task 4: `Reject` and `Ignore` raised by a task

**Files:**
- Modify: `python/burmese/_child/runner.py` (`_trace`), `crates/burmese-worker/src/ipc.rs` (`parse_outcome`), `crates/burmese-worker/src/pool.rs` (`OutcomeState`), `crates/burmese-worker/src/consumer.rs` (`finish`, `settle`)
- Modify: `sampleapp/tasks.py`, `tests/test_celery_baseline.py`, `tests/test_child_runner.py`

**Interfaces:**
- Produces: outcome states `"IGNORED"` and `"REJECTED"` (with `"requeue": bool` in the outcome dict) → `OutcomeState::Ignored` and `OutcomeState::Rejected { requeue: bool }`.
- Behavior (decision 7): `Ignored` → ack if not yet acked, store nothing, record nothing. `Rejected{requeue: true}` → `acks_late`: `requeue`; early-acked: nothing more. `Rejected{requeue: false}` → ack, store FAILURE with the `Reject` exception (`exc_module "celery.exceptions"`), record Failed.
- In `_trace`, `except Ignore` and `except Reject` come before `except Exception`. Like Celery's tracer, no `on_failure` for them; `after_return` still runs.

- [ ] **Step 1: Failing tests.** `test_child_runner.py`: `test_ignore_outcome` and `test_reject_outcome` (call `runner.execute` with a job for new sample tasks; `state == "IGNORED"`, `state == "REJECTED"` and `requeue is True/False`). Consumer unit test `reject_and_ignore_settle` covering the three behaviors.
- [ ] **Step 2: Run them.** Expected: FAIL.
- [ ] **Step 3: Implement.**
- [ ] **Step 4: Sample tasks:** `ignores` (writes `testapp:ran:<id>` then raises `Ignore()`); `late_rejects_once` (`acks_late=True, bind=True`; first attempt `raise Reject(requeue=True)`, second returns `"second"`); `rejects` raises `Reject(requeue=False)`.
- [ ] **Step 5: Baseline tests:**
  - `test_ignore_stores_nothing`: after `wait_for(redis has testapp:ran:<id>)` plus 1 s, state `PENDING`.
  - `test_reject_requeue_acks_late`: `get(timeout=20) == "second"`.
  - `test_reject_no_requeue_fails`: `@pytest.mark.skipif(celery.VERSION < (5, 7), reason="5.3 stores nothing for Reject")`; `get` raises an exception named `Reject`.
- [ ] **Step 6: Run** the new tests on both workers and `cargo test -p burmese-worker`. Expected: PASS.
- [ ] **Step 7: Commit** `feat(worker): Reject and Ignore raised by tasks, as Celery handles them`.

---

### Task 5: Hard time limit

**Files:**
- Modify: `crates/burmese-worker/src/pool.rs` (`Job` fields, per-job timer, `Conn.timed_out`, EOF resolution), `crates/burmese-worker/src/consumer.rs` (`build_job`)
- Modify: `sampleapp/tasks.py`, `tests/test_celery_baseline.py`, `tests/test_e2e_interop.py`
- Test: `crates/burmese-worker/tests/pool.rs`, consumer unit test for `build_job`

**Interfaces:**
- Consumes: `TaskOptions` (Task 1).
- Produces:
  - `Job { ..., time_limit: Option<f64>, soft_time_limit: Option<f64> }` (serialized to the child). `build_job(d: &Delivery, hostname: &str, opts: &TaskOptions) -> Job`: from the header `timelimit [hard, soft]`, each `or` the task option (a `0`/`null` header value falls back).
  - `Outcome::time_limit_exceeded(id: String, hard: f64) -> Outcome`: Failure, `ExceptionInfo { exc_type: "TimeLimitExceeded", exc_message: [hard], exc_module: "billiard.exceptions" }`, traceback `None`.
- Behavior:
  - When `PoolSlot::run` sends a job with a `time_limit`, spawn a timer. When it fires and the job id is still in that conn's `in_flight`: insert the id into `conn.timed_out: HashSet<String>`, log error `"Hard time limit ({hard}s) exceeded for {task}[{id}]"` (Celery's text), SIGKILL the pid.
  - `on_worker_eof`: jobs in `timed_out` resolve to `time_limit_exceeded`, the rest to `worker_lost`.
  - Settle is Task 3's rule (`TimeLimitExceeded` + `acks_on_timeout`).

- [ ] **Step 1: Failing tests.** In `pool.rs`, all with `BURMESE_PY`:
  - `hard_limit_kills_and_reports_time_limit_exceeded`: `processes 1, threads 2`. Job A is `sleep_for(30)` with `time_limit: Some(1.0)`, job B is `sleep_for(30)` with none. A → `TimeLimitExceeded`, `exc_message == [1.0]`, within 5 s. B → `WorkerLostError`. A third job afterwards succeeds (the worker was replaced).
  - `hard_limit_timer_is_disarmed_by_done`: `add` with `time_limit: Some(0.5)` succeeds; after 1 s the worker's pid is unchanged (via `pool.workers()`).

  Consumer unit test `build_job_time_limits_header_then_task`.
- [ ] **Step 2: Run** `make test-rust` (or `BURMESE_PY=.venv/bin/python cargo test -p burmese-worker --test pool hard_limit`). Expected: FAIL.
- [ ] **Step 3: Implement.**
- [ ] **Step 4: Sample task** `hard_limited` (`time_limit=2`): `time.sleep(30)`.
- [ ] **Step 5: Tests.** Baseline `test_hard_time_limit`: `get(timeout=20)` raises an exception named `TimeLimitExceeded`; then `add.delay(1, 1).get(timeout=10) == 2`. E2E (Burmese only, `test_e2e_interop.py`) `test_hard_limit_sibling_worker_lost`: `start_burmese_worker(concurrency=None, extra_args=["--processes", "1", "--threads", "2"])`; send `sleep_for(30)` then `hard_limited`; the sibling's `get` raises `WorkerLostError`.
- [ ] **Step 6: Run** them. Expected: PASS on both workers.
- [ ] **Step 7: Commit** `feat(worker): hard time limits kill the worker process (TimeLimitExceeded)`.

---

### Task 6: Soft time limit in the child

**Files:**
- Modify: `python/burmese/_child/worker.py` (`serve`, `_run_job`), new `python/burmese/_child/limits.py`
- Modify: `sampleapp/tasks.py`, `tests/test_celery_baseline.py`, `tests/test_e2e_interop.py`, new `tests/test_child_limits.py`

**Interfaces:**
- Consumes: `job["soft_time_limit"]` (Task 5).
- Produces, in `burmese._child.limits`: `soft_limit(seconds: float | None, task_name: str, task_id: str) -> ContextManager[None]`. Around `runner.execute`, it raises `celery.exceptions.SoftTimeLimitExceeded()` in the current thread after `seconds`, and logs Celery's warning `"Soft time limit (%ss) exceeded for %s[%s]"`.
  - **Main thread:** `signal.setitimer(ITIMER_REAL, seconds)` plus a SIGALRM handler that raises (installed once in `serve` when `threads == 1`). Disarm with `setitimer(ITIMER_REAL, 0)` on exit.
  - **Other threads:** a `threading.Timer` that, under a per-job lock and only while the job isn't finished, calls `ctypes.pythonapi.PyThreadState_SetAsyncExc(ident, SoftTimeLimitExceeded)`. On exit, under the lock: mark finished, cancel the timer, and clear any pending exception with `PyThreadState_SetAsyncExc(ident, None)`.
- `serve` change: when `threads == 1`, frames are read on a background thread into a `queue.Queue`, and the main thread runs jobs from it in order. `drain`/EOF puts a sentinel. Otherwise keep the `ThreadPoolExecutor`.

- [ ] **Step 1: Failing tests** in `tests/test_child_limits.py` (no worker needed):
  - `test_soft_limit_main_thread_interrupts_sleep`: `with soft_limit(0.2, ...): time.sleep(5)` raises `SoftTimeLimitExceeded` in under 1 s.
  - `test_soft_limit_thread_interrupts_cpu_loop`: in a worker thread, a busy loop under `soft_limit(0.2)` raises it.
  - `test_soft_limit_does_not_leak_into_next_job`: in a thread, run 200 jobs of ~`soft_limit` duration racing the timer (`soft_limit(0.01)` around a 0.01 s busy loop, catching `SoftTimeLimitExceeded` inside). Then run a 0.3 s busy loop with no limit: it completes without an exception.
  - `test_no_limit_is_noop`: `soft_limit(None, ...)` does nothing.
- [ ] **Step 2: Run** `uv run pytest tests/test_child_limits.py -v`. Expected: FAIL (`ModuleNotFoundError`).
- [ ] **Step 3: Implement** `limits.py` and the `serve` main-thread path.
- [ ] **Step 4: Sample task** `soft_limited` (`soft_time_limit=1, time_limit=10`): `try: time.sleep(5) except SoftTimeLimitExceeded: return "soft"`. Plus `soft_limited_cpu` (same limits): a busy loop for up to 5 s, with the same except.
- [ ] **Step 5: Tests.** Baseline `test_soft_time_limit_interrupts_sleep`: `soft_limited.delay().get(timeout=10) == "soft"` (Burmese at `-c 2` resolves to threads=1, the main-thread path). E2E Burmese-only `test_soft_time_limit_threads`: `--processes 1 --threads 2`; `soft_limited_cpu.delay().get(timeout=10) == "soft"`.
- [ ] **Step 6: Run** them plus `uv run pytest tests/test_worker_procs.py` (serve change). Expected: PASS.
- [ ] **Step 7: Commit** `feat(child): soft time limits (SIGALRM at --threads 1, async exception otherwise)`.

---

### Task 7: Rate limits

**Files:**
- Create: `crates/burmese-worker/src/rate.rs` (`TokenBucket`); modify `lib.rs`
- Modify: `crates/burmese-worker/src/consumer.rs` (`consume`, `Held`)
- Modify: `tests/test_celery_baseline.py`

**Interfaces:**
- Consumes: `TaskOptions.rate_limit` (Task 1).
- Produces: `TokenBucket::new(rate_per_sec: f64)` (capacity 1, starts full, as kombu's), `fn can_consume(&mut self, now: Instant) -> bool` (takes a token if available), `fn expected_time(&self, now: Instant) -> Duration`. On tokio's clock, so `tokio::time::pause` drives the tests.
- Consumer behavior (decision 3):
  - Keyed by task name, created lazily from `opts.rate_limit`.
  - A runnable message (fresh, or an ETA message come due) whose bucket refuses is inserted into `held` with `due = now + expected_time` and `Held.rate_limited = true`.
  - When it comes due it is checked against the bucket again (FIFO kept by the `(due, seq)` key).
  - While the number of `rate_limited` entries in `held` ≥ `cfg.sizing.concurrency`, the loop doesn't call `receive`: it waits for the first held entry to come due.
  - Rate-limited held messages are restored at warm shutdown like ETA ones.

- [ ] **Step 1: Failing unit tests** (`rate.rs` and consumer, `#[tokio::test(start_paused = true)]`):
  - `bucket_starts_full_then_refills`: rate 2.0 → first consume ok, second refused, `expected_time ≈ 500ms`, ok after advancing 500 ms.
  - `rate_limited_task_runs_spaced`: 3 messages of a task with `rate_limit: Some(1.0)` → run instants ≥ 1 s apart.
  - `rate_limit_hold_is_bounded`: concurrency 2, 10 rate-limited messages queued → at most 2 held + running at a time; the rest stay in the broker queue (`MemoryBroker` queue length ≥ 6 right after start).
  - `eta_message_respects_rate_limit`.
- [ ] **Step 2: Run** `cargo test -p burmese-worker rate`. Expected: FAIL.
- [ ] **Step 3: Implement.**
- [ ] **Step 4: Baseline test** `test_rate_limit_spaces_runs`: send 3 `rate_limited` (`rate_limit="60/m"`, returns `time.time()`, added in Task 1); the sorted return values are each ≥ 0.8 s apart.
- [ ] **Step 5: Run** it on both workers. Expected: PASS.
- [ ] **Step 6: Commit** `feat(worker): per-task rate limits (kombu token bucket, held unacked)`.

---

### Task 8: SIGQUIT and cold shutdown requeue of `acks_late` work

**Files:**
- Modify: `crates/burmese-worker/src/run.rs` (`Signals` adds SIGQUIT; `on_signal`), `crates/burmese-worker/src/consumer.rs` (`Consumer::cold`, `finish`)
- Modify: `python/burmese/cli.py` (comment at `_exec_supervisor`), `tests/test_e2e_interop.py`

**Interfaces:**
- Produces: `Consumer::cold(&self)` sets an `AtomicBool` in `Inner`. Once set, a job of an `acks_late` task that finishes with a Failure is `restore`d (front of the queue, as warm shutdown does), with no result stored and no Failed event. Early-acked jobs are unchanged (`WorkerLostError` stored).
- `on_signal`: `"SIGQUIT"` → cancel the token if not yet, then cold (`consumer.cold()` and `pool.kill()`), whatever came before. The second SIGINT/SIGTERM also calls `consumer.cold()` before `pool.kill()`. `on_signal` gains a `&Consumer` parameter.

- [ ] **Step 1: Failing tests.** Consumer unit test `cold_restores_only_acks_late`: two gated jobs, one `acks_late`. Call `cold()`, then release both with WorkerLostError outcomes. The `acks_late` message is back in the queue with no result; the other has a `WorkerLostError` result. E2E Burmese-only `test_sigquit_cold_requeues_acks_late`: worker A runs `late_sleep` (`acks_late=True`, `sleep 30`, add the sample task); after STARTED, `os.kill(pid, SIGQUIT)`; A exits non-zero within 5 s; the queue (`LLEN celery`) has 1 message; worker B started afterwards picks it up (state STARTED again).
- [ ] **Step 2: Run** them. Expected: FAIL.
- [ ] **Step 3: Implement.**
- [ ] **Step 4: Run** `cargo test -p burmese-worker` and the e2e test. Expected: PASS.
- [ ] **Step 5: Commit** `feat(worker): SIGQUIT cold shutdown; cold shutdown requeues acks_late tasks`.

---

### Task 9: Config keys, startup warnings, docs

**Files:**
- Modify: `python/burmese/cli.py` (`UNSUPPORTED_TASK_OPTIONS`, `_unsupported_settings`)
- Modify: `tests/test_cli.py`
- Modify: `docs/operations.md`, `CLAUDE.md` (Current state)

**Interfaces:**
- `UNSUPPORTED_TASK_OPTIONS = ("retry_on_worker_lost",)`; comment "roadmap: not planned yet".
- New `UNSUPPORTED_WORKER_SETTINGS = {"worker_soft_shutdown_timeout": 0.0, "worker_eta_task_limit": None}`: warn when `conf.get(key, default)` differs from the default (keys absent on 5.3 read as the default).

- [ ] **Step 1: Failing tests** in `test_cli.py`:
  - `test_task_options_now_supported`: an app task with `acks_late=True, time_limit=5, rate_limit="1/s"` produces no warning.
  - `test_retry_on_worker_lost_warned`: skip if Celery < 5.5 (`not hasattr(Task, "retry_on_worker_lost")`).
  - `test_soft_shutdown_timeout_warned`: `conf.worker_soft_shutdown_timeout = 5`, skipped when the key doesn't exist.
  - `test_prefetch_settings_silently_accepted`: `worker_prefetch_multiplier = 1` and `worker_disable_prefetch = True` → no warning.
- [ ] **Step 2: Run** `uv run pytest tests/test_cli.py -v`. Expected: FAIL.
- [ ] **Step 3: Implement.**
- [ ] **Step 4: Docs.**
  - `docs/operations.md`: replace the "Ignored for now" row (line 51) with what each option does.
  - Add a "Time limits" subsection: soft limits and blocking calls at `--threads > 1`; a hard limit kills the process and its siblings get `WorkerLostError`, and `--threads 1` is the Celery-identical setting; hooks don't run for hard timeouts.
  - Add a "Prefetch" note (decision 2) and the rate-limit hold cap.
  - In the shutdown section: SIGQUIT and cold requeue of `acks_late` work; early-acked jobs store `WorkerLostError`, not 5.7's RETRY.
  - Note the dashboard STARTED limit for `Ignore`/requeue, and `Reject(requeue=False)` following 5.7.
  - CLAUDE.md "Current state": task options travel in the hello (`burmese._app.task_options` → `TaskOptions`); the pool owns hard limits, the child owns soft limits; `Broker::requeue`.
- [ ] **Step 5: Run** `make lint` and `make test`. Expected: all pass (baseline: Python 109 passed + new, 2 skipped Linux-only).
- [ ] **Step 6: Commit** `docs: iteration 4 task options in operations and CLAUDE.md` (with the cli change: `feat(cli): ...` if kept separate).
