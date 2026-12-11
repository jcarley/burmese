import json
import os
from pathlib import Path

BASE_DIR = Path(__file__).resolve().parent.parent
SECRET_KEY = "burmese-test-app-not-secret"
DEBUG = True
ALLOWED_HOSTS = ["*"]

INSTALLED_APPS = [
    "django.contrib.admin",
    "django.contrib.auth",
    "django.contrib.contenttypes",
    "django.contrib.sessions",
    "django.contrib.messages",
    "django.contrib.staticfiles",
    "sampleapp",
    "burmese.contrib.django",
]
MIDDLEWARE = [
    "django.contrib.sessions.middleware.SessionMiddleware",
    "django.contrib.auth.middleware.AuthenticationMiddleware",
    "django.contrib.messages.middleware.MessageMiddleware",
]
ROOT_URLCONF = "proj.urls"
TEMPLATES = [
    {
        "BACKEND": "django.template.backends.django.DjangoTemplates",
        "APP_DIRS": True,
        "OPTIONS": {
            "context_processors": [
                "django.template.context_processors.request",
                "django.contrib.auth.context_processors.auth",
                "django.contrib.messages.context_processors.messages",
            ]
        },
    }
]
DATABASES = {
    "default": {"ENGINE": "django.db.backends.sqlite3", "NAME": BASE_DIR / "db.sqlite3"}
}
DEFAULT_AUTO_FIELD = "django.db.models.BigAutoField"
USE_TZ = True
STATIC_URL = "static/"

_REDIS_URL = os.environ.get("BURMESE_TEST_REDIS_URL", "redis://localhost:6379/15")
CELERY_BROKER_URL = _REDIS_URL
# Tests set BURMESE_TEST_RESULT_BACKEND="" to run without a result backend.
CELERY_RESULT_BACKEND = os.environ.get("BURMESE_TEST_RESULT_BACKEND", _REDIS_URL) or None
CELERY_BROKER_TRANSPORT_OPTIONS = json.loads(os.environ.get("BURMESE_TEST_TRANSPORT_OPTIONS", "{}"))
if "BURMESE_TEST_VISIBILITY_TIMEOUT" in os.environ:
    CELERY_BROKER_TRANSPORT_OPTIONS["visibility_timeout"] = os.environ[
        "BURMESE_TEST_VISIBILITY_TIMEOUT"
    ]
if "BURMESE_TEST_RETRY_ON_STARTUP" in os.environ:
    CELERY_BROKER_CONNECTION_RETRY_ON_STARTUP = os.environ["BURMESE_TEST_RETRY_ON_STARTUP"] == "1"
if "BURMESE_TEST_CONNECTION_MAX_RETRIES" in os.environ:
    CELERY_BROKER_CONNECTION_MAX_RETRIES = int(os.environ["BURMESE_TEST_CONNECTION_MAX_RETRIES"])
if "BURMESE_TEST_TASK_QUEUES" in os.environ:
    from burmese import Queue

    CELERY_TASK_QUEUES = [Queue(q) for q in os.environ["BURMESE_TEST_TASK_QUEUES"].split(",")]
if os.environ.get("BURMESE_TEST_TASK_LOGGING") == "1":
    # celery.task configured by the app, root logger left alone.
    LOGGING = {
        "version": 1,
        "disable_existing_loggers": False,
        "formatters": {"app": {"format": "app-task-log: %(message)s"}},
        "handlers": {"stderr": {"class": "logging.StreamHandler", "formatter": "app"}},
        "loggers": {"celery.task": {"handlers": ["stderr"], "level": "INFO", "propagate": False}},
    }
