# Running Burmese in production

Operational notes for `burmese -A proj worker` and for apps built on the
`burmese` package. Where Burmese differs from Celery, it says so.

## Requirements

- **Redis 6.0 or newer.** Burmese sends `BRPOP` with a fractional timeout,
  which Redis 5 rejects. Redis is both the broker and the result backend;
  `redis://` and `rediss://` URLs are supported, sentinel and Unix sockets are
  not.
- Python 3.10+, Linux or macOS. Celery isn't needed. The worker also runs
  unchanged Celery apps (`celery.Celery`), which need Celery 5.3+ installed
  (tested with 5.3.6 and 5.7); `pip install "burmese[interop]"` pulls it in.

## Processes

`burmese worker` loads your app once to read its configuration, then re-execs
(same PID) into `python -m burmese._supervise`, the Rust supervisor, which
imports nothing but Burmese's extension. The supervisor starts a **zygote**
that loads the app, `gc.freeze()`s it and forks the worker processes
(`--processes`, each running `--threads` tasks at once). Only the zygote and
the workers hold the app; the supervisor stays small.

### Running as PID 1 (containers)

Run under an init: `docker run --init`, `tini`, or `dumb-init`. If the zygote
dies, its workers are re-parented to PID 1; without an init that reaps them,
they stay zombies. Burmese deliberately doesn't reap arbitrary children itself
(a `waitpid(-1)` loop would steal exit statuses from the supervisor's own
child handling).

Signals work as in Celery: the first SIGTERM/SIGINT is a warm shutdown
(stop consuming, give ETA- and rate-limit-held messages back, wait for
running tasks). A second one, or SIGQUIT at any time, is cold: the workers
are killed. Their early-acked tasks fail with `WorkerLostError`. Their
`acks_late` tasks' messages go back on their queues at once, for another
worker to run, as Celery 5.5+ leaves them for redelivery. (Celery 5.5+
stores RETRY "cancelled by Celery" for an early-acked task it cancels; the
message is already gone, so nothing would retry it, and Burmese stores
`WorkerLostError` instead.) Children ignore SIGINT/SIGTERM/SIGQUIT, so a
group-wide signal (`tini -g`, systemd `KillMode=control-group`, Ctrl-C,
Ctrl-\\) is handled once, by the supervisor.

## Configuration read from `app.conf`

`burmese.Celery` reads configuration as Celery does: `Celery(main, broker=,
backend=, include=)`, `config_from_object()` with a module path or an object
and an optional `namespace` (Django: `namespace="CELERY"` reads only
`CELERY_*` settings), and `conf.update()`. Keys are Celery's lowercase names,
with Celery 5.7's defaults; Celery's old uppercase names (`BROKER_URL`, ...)
aren't read. Sources stay live, as in Celery: a setting changed on the object
later (Django's `override_settings`) is seen. The `CELERY_BROKER_URL` and
`CELERY_RESULT_BACKEND` environment variables win over the configuration, as
in Celery. Keys Burmese doesn't use are kept, so the worker can warn about
them.

| Celery setting | Burmese |
| --- | --- |
| `broker_url`, `result_backend` | Redis only; anything else fails at startup. No `result_backend`: results aren't stored (Celery's `DisabledBackend`). |
| `task_queues`, `task_default_queue`, `-Q` | Without `-Q`, every queue in `task_queues` (else `task_default_queue`), as Celery does. |
| `broker_transport_options` | `visibility_timeout`, `priority_steps`, `sep`, `socket_timeout`, `socket_connect_timeout` are used. Connection tuning (`retry_on_timeout`, `socket_keepalive`, `health_check_interval`, `max_connections`, ...) is ignored. Options that change key names or delivery (`global_keyprefix`, `unacked_key`, `unacked_index_key`, `unacked_mutex_key`, a non-default `queue_order_strategy`, `ack_emulation`, `body_encoding`) **fail at startup**. Unknown keys (AMQP-only ones such as `confirm_publish`, leftovers) are ignored with a startup warning. |
| `redis_socket_timeout`, `redis_socket_connect_timeout` | Result-backend timeouts (Celery's defaults: 120 s, none). |
| `broker_connection_retry_on_startup`, `broker_connection_max_retries` | Startup waits for Redis with kombu's 2 s, 4 s, ... 30 s intervals (default 100 retries; `0`/`None`: forever). Disable to fail at once. |
| `worker_concurrency`, `-c` | Total concurrent tasks (processes × threads). |
| `worker_max_tasks_per_child`, `worker_max_memory_per_child` | A worker over either is drained (finishes its tasks) and re-forked. |
| `worker_hijack_root_logger`, `worker_log_format`, `worker_task_log_format` | Task logging at `-l` level, below. |
| `result_expires` | TTL of stored results, and of Burmese's own task records (`burmese:task:<id>`, kept in the broker's Redis; 1 day when results never expire). Records keep the last 8 KB of a traceback. |
| `acks_late`, `reject_on_worker_lost`, `acks_on_failure_or_timeout` (5.5+: `acks_on_failure`, `acks_on_timeout`), `ignore_result`, `store_errors_even_if_ignored`, `track_started` (config, `task_annotations` or `@app.task(...)`) | As Celery 5.7's worker. `acks_late` acks after the result is stored; a lost worker requeues the message only with `reject_on_worker_lost`, a hard time limit only when `acks_on_timeout` is off (its `TimeLimitExceeded` is stored first, as Celery does). A running `acks_late` task stays unacked: one that runs longer than `visibility_timeout` (default 1 h) is restored by the visibility sweep and runs twice; raise the timeout above your longest task. `track_started` stores STARTED with `{pid, hostname}`. |
| `time_limit`, `soft_time_limit`, `timelimit` message header | See [Time limits](#time-limits). The header wins over the task's option. |
| `rate_limit`, `worker_disable_rate_limits` | Per task, per worker: kombu's token bucket (capacity 1). See [Delivery semantics](#delivery-semantics-worth-knowing). |
| `worker_prefetch_multiplier`, `worker_disable_prefetch` | Accepted, no effect: Burmese never prefetches. See [Delivery semantics](#delivery-semantics-worth-knowing). |
| `retry_on_worker_lost` (task option), `worker_soft_shutdown_timeout`, `worker_eta_task_limit` (Celery 5.5+) | **Not supported**; a startup warning names them when set. |
| Celery signals (`task_prerun`, `task_failure`, `worker_process_init`, ...) | **Not sent yet**; a startup warning names the signals the app has receivers for. |

### Redis timeouts

Every Redis command except the blocking `BRPOP` has a response timeout:
`broker_transport_options["socket_timeout"]` (default **10 s**) for the broker
and Burmese's task records, `redis_socket_timeout` for the result backend.
Connection attempts time out after `socket_connect_timeout` (default **5 s**).
These cover ordinary stalls (a `BGSAVE` fork, a failover, a slow TLS link);
redis-rs's own 0.5 s default would lose messages on them. `BRPOP` has no
response timeout; a reply later than its timeout + 10 s means a dead link and
the connection is rebuilt.

## Clients: publishing and waiting

The `burmese` package publishes and waits through Rust (`burmese._native.Client`),
over the same Redis settings and timeouts as the worker.

- **Publishing.** `.delay()`, `.apply_async()` and `send_task()` build a
  Celery protocol v2 message (headers, properties and body as Celery 5.7
  writes them) and `LPUSH` it onto the queue's list, or its priority list.
  `expires` also sets the message's `expiration`. A naive `eta` or `expires`
  datetime is sent as is, and workers (Celery's and Burmese's) read it as UTC,
  as in Celery 5.7. A task published from inside a task carries the running
  task's `root_id` and `parent_id`. A publish that fails on a connection error
  is retried 3 times (0 s, 0.2 s, 0.2 s apart: Celery's default
  `task_publish_retry_policy`); a timeout isn't, since the message may have
  been queued and a retry would run the task twice.
- **Argument check.** Before publishing (eagerly too), the arguments are bound
  to the task function's signature and a mismatch raises `TypeError`, as
  Celery's `typing` check does. Off with `typing=False` on the task or
  `Celery(strict_typing=False)`.
- **Routing.** The queue comes from the call's `queue=`, else `task_routes`,
  else `task_default_queue`. `task_routes` takes a dict (exact names, globs,
  `re.compile()` patterns), a list of those, or router functions; a route's
  value may be a queue name or a dict with `queue` and `priority`.
- **Waiting.** `AsyncResult.get()` reads the stored result; when it isn't
  ready yet it subscribes to the result's channel (`celery-task-meta-<id>`)
  and reads again, as Celery's Redis backend does, so a result stored before
  the subscribe isn't missed. A dropped subscription is reopened. Custom
  states (`update_state(state="PROGRESS", meta=...)`) read as not ready, with
  `.state` and `.info` showing them. It
  rereads every `redis_socket_timeout` (Celery's default: 120 s) while waiting, and `timeout=` raises
  `TimeoutError`. Ctrl-C interrupts it. Without `result_backend`, `.get()`
  raises `NotImplementedError` (Celery's "No result backend is configured").
  `.get()` inside a task raises `RuntimeError`, as Celery's does.
- **Connections.** One client per process, made on first use and remade after
  a fork. Worker processes make theirs after they are forked from the zygote,
  which never opens a connection.
- **Retries.** `self.retry()` republishes the message with the same task id,
  `retries + 1` and the original queue and priority (Celery's defaults:
  `max_retries` 3, `default_retry_delay` 180 s). A failed republish turns into
  `Reject(requeue=False)`, as Celery does. In eager mode the task runs again
  at once, as Celery's `apply()` does.
- **Eager mode.** With `task_always_eager`, `.delay()` runs the task in the
  caller and returns an `EagerResult`; `task_eager_propagates` re-raises its
  exception. Arguments go through the JSON serializer first, as in Celery; one
  that can't be encoded raises `burmese.exceptions.EncodeError` (kombu's in
  Celery), eagerly or not.

## Memory limit

A worker whose peak RSS (`ru_maxrss`, as Celery measures it) exceeds the limit
after a task is drained and re-forked. The limit is
`worker_max_memory_per_child` (KiB) if set, used as given. Otherwise, inside a
cgroup v2 memory limit, it is derived:
`(0.8 × memory.max − supervisor RSS) / processes`. The cgroup is found from
`/proc/self/cgroup` (so the limit is seen with `--cgroupns=host`, under
systemd, and in runtimes that don't namespace cgroups); the tightest limit on
it or an ancestor counts. Set `BURMESE_CGROUP_ROOT` if cgroup v2 isn't
mounted at `/sys/fs/cgroup` (hybrid hosts: `/sys/fs/cgroup/unified`).

A forked worker's `ru_maxrss` includes the app it was forked with from its
first moment. If the derived limit isn't above that baseline (the zygote's or
a worker's RSS at start), every task would re-fork its worker, so the derived
limit is **turned off** with a warning, and the banner says so. Give the
container more memory, run fewer `--processes`, or set
`worker_max_memory_per_child` to force a limit.

## Delivery semantics worth knowing

- **Non-JSON and compressed messages are acked and dropped**, as Celery does
  with a message it can't decode. Burmese accepts only the JSON serializer
  without compression. In a mixed fleet where Celery workers accept pickle (or
  compressed messages), Burmese workers will consume and drop those messages:
  route them to queues only Celery consumes.
- **ETA/countdown messages are held in memory, unacked**, until due (as in
  Celery). A message held longer than `visibility_timeout` (default 1 h) is
  restored by the visibility sweep and can run twice; keep ETAs shorter than
  the visibility timeout or raise it. Warm shutdown gives held messages back
  (within 30 s in all); what it can't is left for the sweep.
- Early ack, as Celery's default: a message is acked when it is handed to a
  worker thread, so a task whose worker dies is not redelivered; it fails with
  `WorkerLostError`. `acks_late` tasks are acked after they finish.
- **No prefetch.** A message is received only when a worker thread is free to
  run it, as with Celery's `worker_disable_prefetch = True`. Celery's default
  (`worker_prefetch_multiplier = 4`) reserves up to 4 × concurrency more
  messages per worker; those wait behind long tasks, and after a crash they
  wait for the visibility timeout. Burmese accepts the setting and ignores it.
- **Rate-limited messages are held in memory, unacked,** like ETA messages,
  until their task's bucket has a token. At most `concurrency` of them are
  held at once; while that many are, the worker receives nothing more, so the
  rest wait in Redis (other workers can take them). A held message's `expires`
  still applies. As with ETAs, a message held longer than `visibility_timeout`
  runs twice: keep `concurrency / rate` (the longest wait) under it, or raise it.
- **`Reject` and `Ignore` raised by a task.** `Ignore` acks and stores
  nothing. `Reject(requeue=True)` puts an `acks_late` task's message at the
  back of its queue (kombu's `reject(requeue=True)`); for an early-acked task
  it does nothing more. `Reject(requeue=False)` stores FAILURE, as Celery 5.7
  does (5.3 stores nothing). The dashboard keeps showing an ignored or
  requeued task as started until it is received again.

## Time limits

- **Hard (`time_limit`):** the supervisor kills the task's worker process at
  the limit, and the task fails with `TimeLimitExceeded`. A thread can't be
  stopped, so with `--threads N > 1` the **other tasks running in that
  process fail too**, with `WorkerLostError` (redelivered only under
  `acks_late` + `reject_on_worker_lost`). `--threads 1` gives Celery's
  behavior: one task per process. Task hooks (`on_failure`, `after_return`)
  don't run for a hard timeout: Celery runs them in its main process, and
  Burmese's supervisor doesn't load the app.
- **Soft (`soft_time_limit`):** `SoftTimeLimitExceeded` is raised in the
  task. With `--threads 1` the task runs on the process's main thread and the
  limit comes as a signal, as in Celery, so it interrupts `time.sleep`,
  socket reads and other blocking calls. With `--threads N > 1` it is raised
  in the task's thread the next time that thread runs Python code: a task
  blocked in a C call (a socket read, `time.sleep`) gets it only when the call
  returns. Use a hard limit as the backstop, or `--threads 1` for tasks that
  rely on the soft limit interrupting I/O.

## Task logging

With `-l LEVEL` (default `warning`, as Celery), workers log at that level to
stderr in Celery's formats, so `get_task_logger(__name__).info(...)` in a task
shows as it does under `celery worker -l info`; the supervisor forwards child
output to its own log (lines over 64 KiB are split). Forwarded child output,
the banner and the `ready.` line show at every level, so a task's stderr
(tracebacks included) isn't lost at `-l error`. This happens only when
`worker_hijack_root_logger` is true (the default) and the app hasn't
configured the root logger itself (e.g. through Django's `LOGGING`). A `celery.task` logger the app gave its own handler is left alone too, so task lines aren't printed twice.

## Dashboard (Django admin)

Add `"burmese.contrib.django"` to `INSTALLED_APPS` and run `migrate` (it
creates no table, only the `burmese.view_task` and `burmese.change_task`
permissions): the admin gets Burmese > Tasks, with Queues and Workers pages.
Superusers see it; other staff need `view_task` to look and `change_task` to
retry or delete tasks. The app is the current app, Burmese's or else
Celery's (a standard Django project sets it in `proj/__init__.py`), or
`BURMESE_CELERY_APP = "proj.celery:app"`. It reads
the same queues as a worker without `-Q` (`task_queues`, else
`task_default_queue`), 50 tasks a page, newest first. "Live poll" reloads the
page every 3 s.

- **Filters.** Queued is what waits in the queue lists now. Scheduled is a
  message a Burmese worker holds until its ETA; Retried is a task in RETRY or
  a retry waiting out its countdown (a retry without a countdown runs at once
  and shows as Running). Records written before the upgrade appear under the
  other filters after their next event (they show under All meanwhile).
- **Tasks run by a Celery worker** have no Burmese record. The dashboard
  records a PENDING one for each message it shows under Queued, and shows its
  Celery result (state, result or exception) under All, labelled "run by a
  Celery worker", never under Succeeded or Failed. A task that left the queue
  before anyone looked at Queued doesn't appear.
- **Queues** lists the configured queues, then any other queue a live Burmese
  worker consumes (`-Q`), with the messages waiting in each (every priority
  counted) and how many live workers consume it.
- **Workers** lists the live Burmese workers (hostname, pid, processes ×
  threads, queues, start time, last heartbeat). Each worker refreshes its
  record every 10 s; the record expires 60 s after the last refresh, so a
  killed worker disappears within a minute. A warm shutdown removes it once
  the worker has drained. Workers are keyed by node name (`-n`), so two
  workers with the same name on one host show as one, as with Celery: give
  each its own `-n`. Real Celery workers aren't listed. Under Running, a task
  whose worker is no longer listed is marked "(worker gone)".
- **Retry** (failed tasks a Burmese worker ran, from the Failed list or the
  task's page) publishes the message the task failed with again: same task id,
  arguments and `retries`, a new delivery tag, no ETA or expiry. The record
  moves to Queued at once, so a second click does nothing. A Burmese worker
  stores the message with each failure (so a failed record holds one more
  copy of it until it expires); failures from a real Celery worker, or from
  before the upgrade, have none and can only be deleted. The record is
  marked first and the message published second: if the dashboard process
  dies in between, the record shows Queued with no message to run (never two
  messages); if publishing fails, the record goes back to Failed.
- **Delete** removes Burmese's record only; the task's Celery result
  (`celery-task-meta-<id>`) stays until it expires, so `AsyncResult` still
  sees it.
- **Redis.** Each web process connects once, on first use (again after a
  fork), with one connection for reading the queues (`LLEN`/`LRANGE` only:
  the dashboard can't take a message), one for the task records and workers,
  one for publishing retries and one for the result backend. Besides retry
  and delete, its only writes are those PENDING records and trimming
  expired entries from the `burmese:tasks:<BUCKET>` indexes it reads.

## Startup and failures

- A worker process that doesn't come up within 60 s (fork) or 180 s (spawn)
  is killed and relaunched.
- A worker that exits without completing any task is relaunched with growing
  backoff (up to 10 s), so a crash right after fork doesn't loop hot.
- If the zygote dies, a new one is started and the workers are re-forked from
  it.
