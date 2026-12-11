"""Entry point for Burmese child processes.

    python -m burmese._child zygote --app SPEC --socket PATH [--loglevel L]
    python -m burmese._child worker --app SPEC --socket PATH [--loglevel L] --worker-id N --threads N

``zygote`` loads the app once and forks worker processes on request.
``worker`` is ``--start-method spawn``: it loads the app itself and serves.
"""

import signal

# First: a terminal's Ctrl-C or Ctrl-\ (and a group-wide SIGTERM from systemd, tini -g or
# `kill -TERM -<pgid>`) reaches the whole process group, and only the
# supervisor decides when to shut down. It stops children by draining them,
# closing their socket (EOF), or SIGKILL.
signal.signal(signal.SIGINT, signal.SIG_IGN)
signal.signal(signal.SIGTERM, signal.SIG_IGN)
signal.signal(signal.SIGQUIT, signal.SIG_IGN)  # Ctrl-\ reaches the group too

import argparse  # noqa: E402
import sys  # noqa: E402


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="python -m burmese._child")
    parser.add_argument("mode", choices=["zygote", "worker"])
    parser.add_argument("--app", required=True)
    parser.add_argument("--socket", required=True)
    parser.add_argument("--worker-id", type=int, default=0)
    parser.add_argument("--threads", type=int, default=1)
    parser.add_argument("--loglevel", default="WARNING")
    args = parser.parse_args(argv)

    if args.mode == "zygote":
        from burmese._child.zygote import main as zygote_main

        return zygote_main(args.app, args.socket, args.loglevel)

    from burmese._app import load_app, setup_logging, task_options
    from burmese._child.worker import serve

    app = load_app(args.app)
    setup_logging(app, args.loglevel)
    return serve(app, args.socket, args.worker_id, args.threads, tasks=sorted(app.tasks.keys()),
                 options=task_options(app))


if __name__ == "__main__":
    sys.exit(main())
