# Golden wire fixtures from real Celery

Captured by `make fixtures` (`tests/capture_fixtures.py`) against a real Celery
worker (prefork, `-c 2`) and a real Redis, using the Django test app in
`testapps/django_app`. One directory per Celery version; `VERSIONS.txt` in each
lists the exact package versions.

| Dir | celery | kombu | billiard | redis-py |
|---|---|---|---|---|
| `celery-5.3/` | 5.3.6 | 5.3.7 | 4.2.4 | 5.3.1 |
| `celery-5.7/` | 5.7.0 | 5.7.0 | 4.3.2 | 8.2.0 |

(5.3 is pinned `kombu<5.4 billiard<4.3` in a throwaway venv: unpinned, pip pulls a
kombu that rejects redis-py 5.x, and billiard 4.3 defaults to `spawn` on macOS,
which breaks Celery 5.3's `fast_trace_task`. Neither is a protocol matter.)

**All files are byte-exact.** Messages are the exact string from `LRANGE`;
results are the exact `GET` value of `celery-task-meta-<id>`. Do not
pretty-print or re-serialize. Task ids are fixed: `00000000-0000-4000-8000-0000000000NN`
(see table). The files contain host-specific values (`origin`
`gen<pid>@<hostname>`, `reply_to`, `delivery_tag`, absolute paths in tracebacks,
and timestamps), so golden tests should compare structure/selected fields, not whole files.

## Layout

Per version dir:

| File | What it is |
|---|---|
| `messages/<case>.json` | The message as LPUSHed to the queue (kombu Redis envelope: `body` base64 JSON, `headers`, `properties`, ...). Captured before any worker ran. |
| `results/<case>.json` | Value of `celery-task-meta-<id>` after a real worker processed the case. |
| `unacked.json` | Raw `HGET unacked <tag>` while a live worker held the `countdown` message (ETA task, id `...0010`). It is a JSON array `[message, exchange, routing_key]` = `[{...}, "", "celery"]`. |
| `retry_unacked.json` | Raw `HGET unacked <tag>` value of the republished retry message (same array shape). |
| `VERSIONS.txt` | `pip freeze` of celery/kombu/billiard/vine/redis/django. |

Cases (id suffix in parentheses):

| Case | Call | Files |
|---|---|---|
| `add` (01) | `add.delay(2, 3)` | message, result SUCCESS `5` |
| `boom` (02) | `boom.delay("kaboom")` | message, result FAILURE `ValueError` with traceback |
| `countdown` (03) | `add.apply_async((1,1), countdown=30)` | message (`headers.eta` set) |
| `expires` (04) | `add.apply_async((1,1), expires=60)` | message (`headers.expires` set, `properties.expiration` = `"60000"`) |
| `priority` (05) | `add.apply_async((1,1), priority=6)` | message, from list key `celery\x06\x166`; `properties.priority` = 6 |
| `types` (06) | `echo.delay({dt, d, u, s})` | message, result. Datetime/Decimal/UUID use `{"__type__": ..., "__value__": ...}` (`datetime` -> ISO string `"2026-01-02T03:04:05+00:00"`, `decimal` -> `"1.50"`, `uuid` -> `{"hex": "000...001"}`). Non-ASCII is `\u`-escaped (`ensure_ascii`) with the emoji as a surrogate pair `🐍`, in both message body and result. |
| `retry` (07) | `always_retry.delay()` (`retry(exc=RuntimeError("nope"), countdown=1)`, `max_retries=2`) | `messages/retry.json` = the republished retry message (`headers.retries` = 1, `eta` set, `parent_id` = own id, `properties.origin` present); `results/retry_state.json` = RETRY snapshot read between attempts; `results/retry.json` = final FAILURE. |
| `revoked` (08) | `add.apply_async((1,1), expires=now-1s)` | message (`properties.expiration` = `"0"`), result REVOKED `TaskRevokedError("expired")`, module `celery.exceptions` |
| `unknown` (09) | `app.send_task("nope.missing")` | message, result FAILURE `NotRegistered("nope.missing")`, module `celery.exceptions`, `traceback` null |
| `unacked` (10) | worker holding `countdown` message | `unacked.json` |

Caveat for `messages/retry.json` and `retry_unacked.json`: a live worker pops the
retry message at once, so it is read from the `unacked` hash (kombu stores it there
as `json.dumps([message, exchange, routing_key])`). I verified that for every
fixture `json.dumps(json.loads(raw)) == raw`, i.e. the re-serialization is byte-identical
to what kombu LPUSHes, so `messages/retry.json` is the message string as it was
pushed (except `delivery_tag`, which is the tag the worker saw).

## Common to both versions

- Protocol v2 (`headers.lang = "py"`, `headers.task`, `id`, `root_id`, `parent_id`,
  `retries`, `eta`, `expires`, `timelimit = [null, null]`, `argsrepr`, `kwargsrepr`,
  `origin`, `ignore_result`, `replaced_task_nesting = 0`, `stamped_headers = null`,
  `stamps = {}`, `group`, `group_index`, `shadow`).
- `body` is base64 of JSON `[args, kwargs, {"callbacks": null, "errbacks": null, "chain": null, "chord": null}]`;
  `properties.body_encoding = "base64"`, `content-type = application/json`,
  `content-encoding = utf-8`, `delivery_mode = 2`, `properties.delivery_info = {"exchange": "", "routing_key": "celery"}`,
  `properties.priority` = 0 unless set, `properties.correlation_id` = task id.
- Key order inside `headers`/`properties` is the order shown in the files (Python dict order).
- Result JSON: `{"status", "result", "traceback", "children", "date_done", "task_id"}`;
  FAILURE exceptions are `{"exc_type", "exc_message": [args], "exc_module"}`.
  After a retry, the final result also has `"parent_id"` (after `date_done`, before `task_id`).
- RETRY state: `result` is the exception triple, `traceback` ends in
  `celery.exceptions.Retry: Retry in 1s: RuntimeError('nope')`, `date_done` is `null`,
  and `children` is `[[["<own id>", null], null]]` (the retried task listed as its own child).
- A stored FAILURE for `retry` has `exc_message: ["nope"]`, `exc_type: "RuntimeError"`.
- Tracebacks contain absolute paths from the capturing machine and Celery line numbers
  (differ per version) -- assert on content, never equality.

## Differences between 5.3.6 and 5.7.0

1. **`date_done` format.**
   - 5.3: naive UTC, no offset: `"2026-12-10T02:00:25.956008"`.
   - 5.7: timezone-aware, in the *app timezone*: `"2026-12-09T20:01:09.673443-06:00"`.
     The app timezone is Django's `TIME_ZONE` (default `America/Chicago`, the test app does not override it),
     and Celery's `enable_utc` is true, so a UTC-configured app would produce `+00:00`.
     The parser must accept both a naive string (treat as UTC) and an offset string.
     This does not touch `headers.eta`/`expires`: those are offset-aware in both versions
     (`countdown` `eta` is `"2026-12-09T20:01:05.893529-06:00"` in the app timezone in both;
     `revoked` `expires` given as a UTC datetime is `"2026-12-10T02:00:41.077038+00:00"` in both).
2. **`send_task` `ignore_result`.** `unknown.json`: 5.7 has `"ignore_result": null`, 5.3 has `"ignore_result": false`.
   (`delay`/`apply_async` messages have `false` in both.) Treat null as false.
3. **`reply_to` / `properties.origin`.** `reply_to` is a per-app-process UUID and varies; both versions
   include `properties.origin` only on the retry message. In 5.3 the key order is
   `correlation_id, reply_to, origin, delivery_mode, ...`; 5.7 has the same order.
4. **`retry` RETRY result `children`.** Same value in both versions. No structural difference was observed
   in `retry_state.json` besides `date_done` being `null` in both.
5. **Message headers.** No difference observed: 5.3.6 already emits `stamped_headers: null` and `stamps: {}`,
   `replaced_task_nesting`, `ignore_result`, `timelimit`. There is no `stamps` difference.
6. **Result expiry / `unacked` shape.** Identical: `[message, "", "celery"]`.
7. Everything else (priority list key `celery\x06\x166`, REVOKED/NotRegistered results, `types` encoding,
   `properties.expiration` as a string of milliseconds) is identical between versions.

## Regenerating

`make up && make fixtures` (creates `.fixtures-venv-5.3` and `.fixtures-venv-5.7`, gitignored; the dev
`.venv` is untouched). Regeneration changes host-specific values, timestamps and delivery tags, so diffs are expected.
