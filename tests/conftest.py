import os
import shutil
import sys

import pytest

sys.path.insert(0, os.path.dirname(__file__))

from workers import (  # noqa: E402
    APP_DIR,
    start_burmese_worker,
    start_celery_worker,
    stop_worker,
    wait_for,
)

REDIS_URL = os.environ.get("BURMESE_TEST_REDIS_URL", "redis://localhost:6379/15")
os.environ["BURMESE_TEST_REDIS_URL"] = REDIS_URL  # workers inherit this


def _redis_reachable():
    import redis

    try:
        redis.Redis.from_url(REDIS_URL).ping()
        return True
    except redis.exceptions.RedisError:
        return False


def pytest_collection_modifyitems(config, items):
    # Only tests that need Redis (via these fixtures) are skipped.
    if _redis_reachable():
        return
    skip = pytest.mark.skip(reason=f"Redis not reachable at {REDIS_URL}; run `make up`")
    needs = {"django_app", "celery_worker", "redis_client"}
    for item in items:
        if needs & set(getattr(item, "fixturenames", ())):
            item.add_marker(skip)


@pytest.fixture
def redis_client():
    import redis

    return redis.Redis.from_url(REDIS_URL)


@pytest.fixture(autouse=True)
def clean_redis(request):
    if "redis_client" not in request.fixturenames and "django_app" not in request.fixturenames:
        yield
        return
    request.getfixturevalue("redis_client").flushdb()
    yield


@pytest.fixture(scope="session")
def django_app():
    sys.path.insert(0, str(APP_DIR))
    os.environ["DJANGO_SETTINGS_MODULE"] = "proj.settings"
    import django

    django.setup()
    from django.core.management import call_command

    call_command("migrate", verbosity=0, interactive=False)
    from proj.celery import app

    return app


# Modules parametrize the worker with
# `pytest.mark.parametrize("worker_kind", ["celery", "burmese"], indirect=True)`;
# `request.param` is the switch (default: real Celery).
@pytest.fixture
def worker_kind(request):
    return getattr(request, "param", "celery")


@pytest.fixture
def celery_worker(worker_kind, tmp_path, request, django_app):
    log_path = tmp_path / f"{worker_kind}-worker.log"
    starters = {"celery": start_celery_worker, "burmese": start_burmese_worker}
    proc = starters[worker_kind](concurrency=2, log_path=log_path)
    try:

        def ready():
            if proc.poll() is not None:
                raise RuntimeError(f"worker exited early:\n{log_path.read_text()}")
            return " ready." in log_path.read_text(errors="replace")

        wait_for(ready, timeout=30)
        yield proc
    finally:
        stop_worker(proc)
        keep = os.environ.get("BURMESE_TEST_LOGDIR")
        if keep:
            os.makedirs(keep, exist_ok=True)
            shutil.copy(log_path, os.path.join(keep, f"{request.node.name}.log"))
