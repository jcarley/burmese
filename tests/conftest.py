import os
import shutil
import sys

import pytest

sys.path.insert(0, os.path.dirname(__file__))

from workers import (  # noqa: E402
    APP_DIR,
    CELERY_APP,
    start_burmese_worker,
    start_celery_worker,
    stop_worker,
    wait_for,
)

try:
    import celery  # noqa: F401

    HAVE_CELERY = True
except ImportError:  # `make test-no-celery`
    HAVE_CELERY = False

needs_celery = pytest.mark.skipif(not HAVE_CELERY, reason="Celery not installed")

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


@pytest.fixture(scope="session")
def celery_peer_app(django_app):
    """The real-Celery twin of the test app (same task names)."""
    if not HAVE_CELERY:
        pytest.skip("Celery not installed")
    from celery_peer.celery import app

    return app


# The legs a test runs on, as `pytest.mark.parametrize("worker_kind", LEGS, indirect=True)`:
# - "celery": real Celery client and worker on the peer app (the oracle);
# - "burmese-celery-app": Celery client, `burmese -A celery_peer worker`;
# - "burmese": Burmese client, `burmese -A proj worker` (no Celery needed).
LEGS = [
    pytest.param("celery", marks=needs_celery),
    pytest.param("burmese-celery-app", marks=needs_celery),
    "burmese",
]


@pytest.fixture
def worker_kind(request):
    return getattr(request, "param", "celery")


@pytest.fixture
def client_app(worker_kind, django_app, request):
    """The app whose client sends this leg's tasks."""
    if worker_kind == "burmese":
        return django_app
    return request.getfixturevalue("celery_peer_app")


@pytest.fixture
def tasks(client_app):
    """This leg's tasks module: ``sampleapp.tasks`` or its Celery twin."""
    if client_app.main == "celery_peer":
        from celery_peer import tasks
    else:
        from sampleapp import tasks
    return tasks


@pytest.fixture
def celery_worker(worker_kind, tmp_path, request, django_app):
    log_path = tmp_path / f"{worker_kind}-worker.log"
    if worker_kind == "celery":
        proc = start_celery_worker(concurrency=2, log_path=log_path)
    else:
        app = CELERY_APP if worker_kind == "burmese-celery-app" else "proj"
        proc = start_burmese_worker(concurrency=2, log_path=log_path, app=app)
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
