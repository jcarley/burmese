"""The Burmese test app's tasks (sampleapp/tasks.py) on real Celery: the oracle."""

import os
import sys
import time

import redis
from billiard.util import register_after_fork
from celery import Task
from celery.utils.log import get_task_logger

from .celery import app
from django.conf import settings

_HOG = []


def shared_task(*args, **opts):
    """``app.task`` under the Burmese test app's names (``sampleapp.tasks.<fn>``),
    so either app's client can send to either kind of worker."""

    def deco(fun):
        return app.task(name=f"sampleapp.tasks.{fun.__name__}", **opts)(fun)

    if len(args) == 1 and callable(args[0]) and not opts:
        return deco(args[0])
    return deco


class _AfterFork:
    """Set by billiard's after-fork hooks (as kombu/celery register them)."""

    ran = False


_AFTER_FORK = _AfterFork()


def _after_fork(obj):
    obj.ran = True


register_after_fork(_AFTER_FORK, _after_fork)


@shared_task
def add(x, y):
    return x + y


@shared_task
def boom(msg):
    raise ValueError(msg)


@shared_task(bind=True, max_retries=3)
def retry_then_succeed(self):
    if self.request.retries < 2:
        raise self.retry(countdown=1)
    return "ok after 2"


@shared_task(bind=True, max_retries=2)
def always_retry(self):
    raise self.retry(exc=RuntimeError("nope"), countdown=1)


@shared_task
def sleep_for(seconds):
    time.sleep(seconds)


@shared_task
def echo(value):
    return value


@shared_task
def noisy():
    for i in range(10_000):
        print(f"noisy stdout line {i}")
        print(f"noisy stderr line {i}", file=sys.stderr)
    return "quiet"


@shared_task
def die():
    os._exit(1)


@shared_task
def unencodable():
    return {1, 2}


@shared_task(bind=True)
def whoami(self, delay):
    time.sleep(delay)
    return [self.request.id, self.request.retries]


@shared_task
def hog(mb):
    _HOG.append(bytearray(mb * 2**20))
    return mb


@shared_task
def procinfo():
    """[pid, peak RSS in KiB] of the process running the task."""
    import resource

    maxrss = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
    return [os.getpid(), maxrss // 1024 if sys.platform == "darwin" else maxrss]


@shared_task
def sys_exit(code):
    raise SystemExit(code)


@shared_task
def log_info(msg):
    get_task_logger(__name__).info("task says %s", msg)
    return msg


@shared_task
def after_fork_ran():
    return _AFTER_FORK.ran


@shared_task
def count_users():
    from django.contrib.auth.models import User

    return User.objects.count()


class HookedTask(Task):
    def _record(self, task_id, name):
        r = redis.Redis.from_url(settings.CELERY_BROKER_URL)
        r.rpush(f"testapp:hooks:{task_id}", name)

    def before_start(self, task_id, args, kwargs):
        self._record(task_id, "before_start")

    def on_success(self, retval, task_id, args, kwargs):
        self._record(task_id, "on_success")

    def on_failure(self, exc, task_id, args, kwargs, einfo):
        self._record(task_id, "on_failure")

    def on_retry(self, exc, task_id, args, kwargs, einfo):
        self._record(task_id, "on_retry")

    def after_return(self, status, retval, task_id, args, kwargs, einfo):
        self._record(task_id, "after_return")


@shared_task(base=HookedTask)
def hooked(x):
    return x


class CustomCallTask(Task):
    """A base class overriding __call__ and calling super (transaction/Sentry style)."""

    def __call__(self, *args, **kwargs):
        return super().__call__(*args, **kwargs)


@shared_task(base=CustomCallTask, bind=True, max_retries=3)
def custom_call(self, retry):
    if retry:
        raise self.retry(countdown=60)
    return [self.request.id, self.request.retries]


def _attempt(task_id):
    """How many times task ``task_id`` has started (1 on the first run)."""
    r = redis.Redis.from_url(settings.CELERY_BROKER_URL)
    return r.incr(f"testapp:attempts:{task_id}")


@shared_task(bind=True, acks_late=True, reject_on_worker_lost=True)
def late_dies_once(self):
    if _attempt(self.request.id) == 1:
        os._exit(1)
    return "survived"


@shared_task(rate_limit="60/m")
def rate_limited():
    return time.time()


def _mark_ran(task_id):
    redis.Redis.from_url(settings.CELERY_BROKER_URL).set(f"testapp:ran:{task_id}", 1)


@shared_task(bind=True, acks_late=True)
def late_dies(self):
    _attempt(self.request.id)
    os._exit(1)


@shared_task(bind=True, ignore_result=True)
def ignored(self):
    _mark_ran(self.request.id)
    return 1


@shared_task(ignore_result=True, store_errors_even_if_ignored=True)
def ignored_boom():
    raise ValueError("stored")


@shared_task(track_started=True)
def tracked(seconds):
    time.sleep(seconds)
    return seconds


@shared_task(bind=True)
def ignores(self):
    from celery.exceptions import Ignore

    _mark_ran(self.request.id)
    raise Ignore()


@shared_task(bind=True, acks_late=True)
def late_rejects_once(self):
    from celery.exceptions import Reject

    if _attempt(self.request.id) == 1:
        raise Reject("not yet", requeue=True)
    return "second"


@shared_task
def rejects():
    from celery.exceptions import Reject

    raise Reject("no", requeue=False)


@shared_task(time_limit=2)
def hard_limited():
    time.sleep(30)


@shared_task(soft_time_limit=1, time_limit=10)
def soft_limited():
    from celery.exceptions import SoftTimeLimitExceeded

    try:
        time.sleep(5)
    except SoftTimeLimitExceeded:
        return "soft"
    return "not interrupted"


@shared_task(soft_time_limit=1, time_limit=10)
def soft_limited_cpu():
    from celery.exceptions import SoftTimeLimitExceeded

    end = time.monotonic() + 5
    try:
        while time.monotonic() < end:
            pass
    except SoftTimeLimitExceeded:
        return "soft"
    return "not interrupted"


@shared_task(bind=True, acks_late=True)
def late_sleep(self):
    if _attempt(self.request.id) == 1:
        time.sleep(30)
    return "done"
