"""``burmese._config.Settings``: Celery's config, keys and defaults."""

import sys
import types
from datetime import timedelta

import pytest


def test_defaults_match_celery():
    defaults = pytest.importorskip("celery.app.defaults").DEFAULTS
    from burmese._config import DEFAULTS

    for key, value in DEFAULTS.items():
        if key in defaults:  # some are Celery 5.5+ only
            assert defaults[key] == value, key


def test_defaults_read_as_attributes_and_get():
    from burmese._config import Settings

    conf = Settings()
    assert conf.task_default_queue == "celery"
    assert conf.result_expires == timedelta(days=1)
    assert conf.get("worker_eta_task_limit", "off") is None  # a known key: its default
    assert conf.get("not_a_key", "off") == "off"
    with pytest.raises(AttributeError):
        conf.not_a_key  # noqa: B018


def test_namespace_django_like_settings():
    from burmese._config import Settings

    obj = types.SimpleNamespace(
        CELERY_BROKER_URL="redis://h/1",
        CELERY_TASK_ROUTES={"a.*": {"queue": "q"}},
        CELERY_CUSTOM_THING=3,
        DEBUG=True,
    )
    conf = Settings()
    conf.config_from_object(obj, namespace="CELERY")
    assert conf.broker_url == "redis://h/1"
    assert conf.task_routes == {"a.*": {"queue": "q"}}
    assert conf.custom_thing == 3  # unknown keys are kept
    assert "debug" not in conf and "DEBUG" not in conf


def test_lazy_from_object():
    from burmese._config import Settings

    name = "burmese_lazy_conf_mod"
    sys.modules.pop(name, None)
    conf = Settings()
    conf.config_from_object(f"{name}:cfg")
    assert name not in sys.modules  # nothing imported yet
    mod = types.ModuleType(name)
    mod.cfg = types.SimpleNamespace(broker_url="redis://late/0")
    sys.modules[name] = mod
    try:
        assert conf.broker_url == "redis://late/0"
    finally:
        del sys.modules[name]


def test_module_path_and_update_precedence():
    from burmese._config import Settings

    name = "burmese_conf_module"
    mod = types.ModuleType(name)
    mod.broker_url = "redis://mod/0"
    mod.task_default_queue = "fromfile"
    sys.modules[name] = mod
    try:
        conf = Settings(preconf={"broker_url": "redis://ctor/0"})
        conf.config_from_object(name)
        conf.update(task_default_queue="updated")
        assert conf.broker_url == "redis://ctor/0"  # Celery(broker=...) wins over the file
        assert conf.task_default_queue == "updated"
    finally:
        del sys.modules[name]


def test_queue_objects_and_strings():
    from burmese import Queue
    from burmese._config import queue_names

    assert queue_names([Queue("a"), "b", Queue("a")]) == ["a", "b"]
    assert Queue("x", routing_key="x").name == "x"
    assert queue_names(None) == []


def test_namespace_reads_only_its_settings():
    from burmese._config import Settings

    class Source:
        CELERY_BROKER_URL = "redis://x"

        @property
        def EMAIL_TIMEOUT(self):  # noqa: N802 - a deprecated Django setting
            raise AssertionError("read a setting outside the namespace")

    conf = Settings()
    conf.config_from_object(Source(), namespace="CELERY")
    assert conf.broker_url == "redis://x"


def test_source_is_read_live_like_celery():
    # Django's override_settings changes the settings object after the app read it.
    from types import SimpleNamespace

    from burmese._config import Settings

    source = SimpleNamespace(CELERY_TASK_ALWAYS_EAGER=False)
    conf = Settings()
    conf.config_from_object(source, namespace="CELERY")
    assert conf.task_always_eager is False
    source.CELERY_TASK_ALWAYS_EAGER = True
    assert conf.task_always_eager is True
    del source.CELERY_TASK_ALWAYS_EAGER
    assert conf.task_always_eager is False  # back to Celery's default
    conf.task_always_eager = True  # an explicit change still wins
    source.CELERY_TASK_ALWAYS_EAGER = False
    assert conf.task_always_eager is True


def test_broker_and_backend_from_environment(monkeypatch):
    # Celery's Settings.broker_url / result_backend: the environment wins.
    from burmese._config import Settings

    conf = Settings({"broker_url": "redis://conf/0"})
    monkeypatch.setenv("CELERY_BROKER_URL", "redis://env/1")
    monkeypatch.setenv("CELERY_RESULT_BACKEND", "redis://env/2")
    assert conf.broker_url == "redis://env/1"
    assert conf.result_backend == "redis://env/2"
    monkeypatch.delenv("CELERY_BROKER_URL")
    assert conf.broker_url == "redis://conf/0"
