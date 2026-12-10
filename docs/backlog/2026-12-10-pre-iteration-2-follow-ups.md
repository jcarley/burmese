# Follow-ups to finish before iteration 2

The final review of iterations 0–1 left these four items open. They didn't block the merge, but each one is a gap in the drop-in promise or a correctness edge case. Fix them before starting iteration 2 (dashboard v1). They're listed most urgent first.

## 1. Unknown `broker_transport_options` keys stop the worker from starting

**Done (2026-12-10):** unknown keys now warn and the worker starts; key-changing options still fail.

- **Where:** `python/burmese/cli.py`, `_check_transport_options`.
- **Problem:** Any key not on the allow-list stops startup with an error. Celery ignores unknown keys. So an app whose config also carries AMQP-only settings (e.g. `confirm_publish`) or old leftover keys won't start under Burmese. That breaks the drop-in promise.
- **Fix:**
  - Fail only on the known options that change key names or semantics: `global_keyprefix`, `unacked_*` key names, a non-default `queue_order_strategy` / `ack_emulation` / `body_encoding`.
  - Log a warning for any other unknown key and carry on.
- **Test:** A config with `confirm_publish` (or any unknown key) starts and logs a warning. `global_keyprefix` still fails with a clean `error:` line.

## 2. Task log lines can show up twice

**Done (2026-12-10):** a `celery.task` logger with its own (non-null) handler is left alone. Like Celery's `_is_configured`, only that logger's own handlers count, not its parents'.

- **Where:** `python/burmese/_app.py`, `setup_logging`.
- **Problem:** A handler is added to the `celery.task` logger without first checking whether one is already there. Celery does that check (`_is_configured`). An app that configures `celery.task` in Django `LOGGING` but leaves the root logger alone gets every task log line twice.
- **Fix:** Only add the `celery.task` handler when that logger (and its parents up to root) has no handlers yet, the way Celery does.
- **Test:** An app with a `celery.task` handler in `LOGGING` and no root handler gets each task log line exactly once at `-l info`.

## 3. `-l` defaults to `info` where Celery defaults to `WARNING`

**Done (2026-12-10):** `-l` defaults to `warning`; the `burmese::child` target (forwarded child output) is always on, like the banner. `tests/workers.py` still passes `-l info` unless given `loglevel=None`.

- **Where:** `python/burmese/cli.py` (argparse default for `-l/--loglevel`).
- **Problem:** Task logging now works, so a Burmese worker started without `-l` shows info-level task logs that `celery worker` would hide. Related: the supervisor forwards child output at WARN level (target `burmese::child`), so `-l error` drops child stderr, tracebacks included.
- **Fix:**
  - Default `-l` to `warning`, matching Celery.
  - Keep the banner and the "ready." line always visible (they use the always-on `burmese::banner` target).
  - Keep forwarded child stderr visible at `-l error` (forward it at error level, or exempt the `burmese::child` target from the filter).
- **Test:**
  - With no `-l`, an info-level task log line doesn't appear, but the banner and "ready." do.
  - At `-l error`, a task traceback written to stderr still appears.
  - Note: `tests/workers.py` waits for the "ready." line to know the worker is up. Check it still works at the new default.

## 4. A slow fork can leave an extra worker process for one slot

**Done (2026-12-10):** a hello for a slot another process owns (launching with a known pid, running or exiting) is refused and that process killed. A hello for a `Gone` slot or one still waiting for its pid is accepted, as before.

- **Where:** `crates/burmese-worker/src/pool.rs`: `launch_deadline` and `on_worker_hello`.
- **Problem:**
  - In fork mode, the launch deadline can expire while the slot is still waiting for the zygote's "forked" reply, so no pid is known yet.
  - If the zygote is just slow (over 60 s) and later handles the original fork request, the relaunch has already sent a second fork request for the same slot.
  - Both children's hellos are accepted, because the stale-pid check only applies to `Launching { pid: Some(_) }`. The second hello overwrites the slot's phase and leaves an extra process alive.
  - A hello that arrives while the slot is `Gone` (between the kill and the relaunch) is also accepted. That case recovers through EOF.
- **Fix:** Either tag fork requests and hellos with the launch generation and refuse a hello whose generation doesn't match, or refuse a hello for a slot that already has a running connection (and kill that process).
- **Test:** A unit test with a fake zygote that answers the first fork request after the deadline. Assert the slot ends up with exactly one live worker and that the extra pid is killed.
