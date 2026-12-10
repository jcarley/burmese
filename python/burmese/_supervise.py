"""The worker supervisor: ``python -m burmese._supervise --config-fd N``.

``burmese worker`` loads the Celery app only to read its configuration, then
re-execs (same PID) into this module, which imports nothing but ``_native``
and runs the Rust supervisor. So the supervisor never holds a copy of the app
(Django, task modules: often 100-300 MB on real projects) that no task would
use; the app lives only in the zygote and the workers it forks.

The config is read as JSON from file descriptor N (an unlinked file the
launcher wrote): never argv or the environment, where the broker URL's
credentials would show in ``ps`` or reach every child process.
"""

from __future__ import annotations

import json
import os
import signal
import sys


def _config_fd(argv: list[str]) -> int:
    if len(argv) != 2 or argv[0] != "--config-fd" or not argv[1].isdigit():
        raise SystemExit("usage: python -m burmese._supervise --config-fd N")
    return int(argv[1])


def main(argv: list[str] | None = None) -> int:
    # The launcher sets this before exec (Python then installs no SIGINT
    # handler of its own); set again in case we were started some other way.
    # The Rust supervisor handles SIGINT/SIGTERM itself, and a Python handler
    # would be chained after it and raise KeyboardInterrupt on exit.
    signal.signal(signal.SIGINT, signal.SIG_IGN)
    fd = _config_fd(sys.argv[1:] if argv is None else argv)
    with os.fdopen(fd, "rb") as f:
        config = json.load(f)

    from burmese import _native

    try:
        _native.run_worker(config)
    except (RuntimeError, ValueError) as e:
        print(f"error: {e}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
