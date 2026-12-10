# Research: running Python tasks with less memory than Celery

Date: 2026-12-09

**Question:** Celery's prefork pool (one full Python process per concurrency slot) OOMs memory-limited Docker containers and caps scale-out. How can a Rust worker run existing sync Django task code with far less memory, and ideally less CPU?

**Workload context (from the user):** most tasks wait on HTTP calls, email and the database. Only a very few do heavy computation.

## Findings

### Why prefork is heavy

- **Every slot is a full interpreter with Django loaded.** Celery forks after importing the app, so children start out sharing memory copy-on-write (CoW). CPython then breaks that sharing quickly: refcount writes and GC passes dirty the shared pages. Instagram saw a worker's shared memory fall from ~250 MB to ~140 MB within seconds. ([Instagram, 2017](https://instagram-engineering.com/dismissing-python-garbage-collection-at-instagram-4dca40b29172))
- **Spawning fresh processes is worse still.** Celery 5.7's optional `worker_pool_start_method="spawn"` is documented as "higher memory usage (no copy-on-write sharing)". ([Celery optimizing guide](https://docs.celeryq.dev/en/main/userguide/optimizing.html)) Burmese's first draft plan spawned fresh children, which would have used *more* memory than Celery.
- **Per-child size:** anecdotal figures for a Django worker are ~150–400 MB RSS. There is no rigorous benchmark. Measure with PSS/USS (smem, psutil), not RSS.

### Preload then fork, with `gc.freeze()`

- **The recipe:** call `gc.disable()` early, `gc.collect(); gc.freeze()` just before `fork()`, and `gc.enable()` in the child. ([gc docs](https://docs.python.org/3/library/gc.html)) This only stops GC from writing to the frozen objects; refcount writes still erode sharing. CPython core developers expect immortalization to replace it eventually. ([discuss.python.org](https://discuss.python.org/t/it-seems-to-me-that-gc-freeze-is-pointless-and-the-documentation-misleading/71775))
- **Measured in practice:**
  - Rippling (a Django monolith) cut fleet memory by more than 70% with gunicorn preload plus `gc.freeze`. ([Rippling, 2025](https://www.rippling.com/blog/rippling-gunicorn-pre-fork-journey-memory-savings-and-cost-reduction))
  - Bolna: each extra worker cost "tens of MB" PSS, against hundreds of MB imported. ([Bolna, 2026](https://www.bolna.ai/blog/cutting-per-pod-memory-gunicorn-preload))
  - Sidekiq's preload, with no freeze: "20–30% is not uncommon". ([Sidekiq wiki](https://github.com/sidekiq/sidekiq/wiki/Ent-Multi-Process))

### Threads under the GIL

- **Blocking I/O releases the GIL**, so I/O-bound tasks overlap well (libpq/psycopg, HTTP, SMTP). Each extra concurrency slot costs a thread stack plus buffers, a few MB, not a whole interpreter.
- **Precedent:**
  - Sidekiq: one process, many threads.
  - Dramatiq: one process per core × 8 threads. ([Dramatiq guide](https://dramatiq.io/guide.html))
  - Temporal's Python SDK: sync activities on a `ThreadPoolExecutor` by default. ([sdk-python](https://github.com/temporalio/sdk-python))
  - Celery's own `threads` pool.
- **Risks:**
  - CPU-bound tasks hog the GIL.
  - User code that isn't thread-safe can break (module globals, non-thread-safe clients).
  - Django opens one DB connection per thread, so `close_old_connections()` must run around each task; Django 5.1+ also offers psycopg pooling.
  - glibc creates more malloc arenas as threads increase.
  - **A Python thread cannot be killed.** Hard time limits and `revoke(terminate=True)` need a process boundary.

### Free-threaded CPython (no GIL)

- **Status:** officially supported but optional since 3.14 ([PEP 779](https://peps.python.org/pep-0779/)), and still not the default build in 3.15 (released 2026-10-09).
  - Overhead is ~1–8% single-thread CPU and ~15–20% memory. ([free-threading HOWTO](https://docs.python.org/3.14/howto/free-threading-python.html))
  - PyO3 supports it (0.23+, `abi3t` for 3.15+ in 0.29+). ([PyO3 changelog](https://github.com/PyO3/pyo3/blob/main/CHANGELOG.md))
- **Not ready for Django workers:** psycopg 3 free-threading is unfinished ([psycopg#1095](https://github.com/psycopg/psycopg/issues/1095)), and Django has no formal support statement. Importing any extension not marked free-threaded silently re-enables the GIL. ([tracker](https://py-free-threading.github.io/tracking))
- **Verdict:** design for it, don't depend on it.

### Subinterpreters (PEP 684 / PEP 734)

- **Ruled out.** Each interpreter re-imports Django, so memory comes out close to a process.
- PyO3 modules refuse to load in a second interpreter ([PyO3#576](https://github.com/PyO3/pyo3/issues/576), still open). That covers Burmese's own module, plus `cryptography` and `pydantic-core`.

### asyncio

- Each in-flight task costs kilobytes. It fits `async def` tasks only: Django's ORM is still mostly sync, and one blocking call stalls the whole loop.
- **Verdict:** a later, additional executor for `async def` tasks (via pyo3-async-runtimes), not the default.

### Memory guards and allocator

- **Celery:** `worker_max_tasks_per_child`, plus `worker_max_memory_per_child` (KiB, checked after each task).
- **Graceful recycling by RSS:** Granian has `--workers-max-rss` ([Granian](https://github.com/emmett-framework/granian)), and Sidekiq Enterprise has `SIDEKIQ_MAXMEM_MB`, where the child drains and the parent forks a replacement.
- **Container-aware recycling** (reading cgroup v2 `memory.max` / `memory.current`) has no Celery precedent. Burmese can do it.
- **jemalloc** cut Zapier's Celery worker RAM by ~40%. ([Zapier](https://zapier.com/engineering/celery-python-jemalloc/))

### Prior art with a Rust core

- **Temporal's sdk-core:**
  - Rust owns the protocol, polling and state machines, behind a narrow "next task / completion" interface.
  - The language layer chooses threads or coroutines.
  - This is the template for Burmese.
  - ([ARCHITECTURE.md](https://github.com/temporalio/sdk-core/blob/master/ARCHITECTURE.md))
- **Granian** is a Rust server with Python workers × blocking threads and an RSS-based respawn.
- **ArdiQ** (young; not Celery-compatible):
  - Rust plus tokio does Redis I/O outside the GIL; sync tasks run on a thread pool, with an opt-in per-task process executor.
  - Its own benchmark shows ~33 MB RSS per worker.
  - ([PyPI](https://pypi.org/project/ardiq/))
- **Rust Celery crates** are useful as reference only:
  - `celery` (rusty-celery) has been inactive since 2023. Its Redis broker uses polling `RPOP`, has no visibility timeout, and leaves `ack` as `todo!()`.
  - `celery-rs` and `celers` are small or unproven.
  - `rusty-sidekiq` shows that interoperating with another runtime's Redis job protocol is practical.

## Conclusion

The memory win comes from **many threads per process instead of one process per slot**, plus **forking workers from a preloaded, frozen parent** and **recycling workers gracefully before the container limit**. Hard-kill semantics move to the process level. A worker run with one thread per process behaves like Celery's prefork for the few tasks that need that.

| Model | Memory per extra slot (rough) | CPU parallelism | Compatibility risk | Status |
|---|---|---|---|---|
| Spawn N fresh processes | full app (~150–400 MB) | yes | lowest | worst on memory |
| Fork from preloaded zygote + `gc.freeze` | tens of MB PSS, grows | yes | low | mature |
| Threads under GIL (M procs × N threads) | a few MB + a DB connection | I/O overlap only | medium | mature |
| asyncio | KB per task | no | high for sync Django code | later, `async def` only |
| Free-threaded threads | like threads + ~15–20% base | yes | high today (psycopg) | future |
| Subinterpreters | close to a process | yes | very high (PyO3 can't load) | not viable |
