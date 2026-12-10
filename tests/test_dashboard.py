"""The Django admin dashboard (burmese.contrib.django) against real workers."""

import uuid

import pytest
from workers import start_burmese_worker, start_celery_worker, stop_worker, wait_for

URL = "/admin/burmese/task/"


@pytest.fixture
def make_user(django_app):
    from django.contrib.auth.models import User

    made = []

    def make(**kw):
        user = User.objects.create_user(f"u-{uuid.uuid4().hex[:8]}", password="x", **kw)
        made.append(user)
        return user

    yield make
    for user in made:
        user.delete()


@pytest.fixture
def admin_client(make_user):
    from django.test import Client

    client = Client()
    client.force_login(make_user(is_staff=True, is_superuser=True))
    return client


def page(client, filter="all", **params):
    resp = client.get(URL, {"filter": filter, **params})
    assert resp.status_code == 200
    return resp.content.decode()


def shows(client, filter, task_id):
    return lambda: task_id in page(client, filter)


def test_task_moves_through_the_filters_with_a_burmese_worker(admin_client, tmp_path):
    from sampleapp.tasks import add, boom, custom_call, sleep_for

    slow = sleep_for.delay(3)
    later = add.apply_async((1, 2), countdown=60)
    failing = boom.delay("kaboom")
    retrying = custom_call.delay(True)  # retries with countdown=60
    queued = page(admin_client, "queued")
    for r in (slow, later, failing, retrying):
        assert r.id in queued

    proc = start_burmese_worker(log_path=tmp_path / "worker.log")
    try:
        wait_for(shows(admin_client, "running", slow.id))
        wait_for(shows(admin_client, "succeeded", slow.id))
        wait_for(shows(admin_client, "failed", failing.id))
        wait_for(shows(admin_client, "scheduled", later.id))
        wait_for(shows(admin_client, "retried", retrying.id))
        assert "Retry (waiting)" in page(admin_client, "retried")
        assert slow.id not in page(admin_client, "running")
    finally:
        stop_worker(proc)

    detail = admin_client.get(f"{URL}{failing.id}/").content.decode()
    assert "ValueError: kaboom" in detail
    assert "Traceback" in detail
    assert "&#x27;kaboom&#x27;" in detail  # args, escaped


def test_task_run_by_a_celery_worker_shows_in_reduced_form(admin_client, tmp_path):
    from sampleapp.tasks import add

    r = add.delay(4, 5)
    assert r.id in page(admin_client, "queued")  # seen: recorded as queued
    proc = start_celery_worker(log_path=tmp_path / "celery.log")
    try:
        assert r.get(timeout=30) == 9
    finally:
        stop_worker(proc)
    listing = page(admin_client, "all")
    assert r.id in listing
    assert "SUCCESS (run by a Celery worker)" in listing
    assert r.id not in page(admin_client, "succeeded")  # only Burmese's records are bucketed
    detail = admin_client.get(f"{URL}{r.id}/").content.decode()
    assert "<code>9</code>" in detail


def test_access_needs_staff_and_view_permission(make_user):
    from django.contrib.auth.models import Permission
    from django.test import Client

    client = Client()
    assert client.get(URL).status_code == 302  # to the admin login

    user = make_user(is_staff=True)
    client.force_login(user)
    assert client.get(URL).status_code == 403
    user.user_permissions.add(Permission.objects.get(codename="view_task"))
    assert client.get(URL).status_code == 200


def test_live_poll_refreshes_the_page(admin_client):
    refresh = '<meta http-equiv="refresh" content="3">'
    assert refresh not in page(admin_client)
    assert refresh in page(admin_client, poll="1")


def test_unknown_task_is_404(admin_client):
    assert admin_client.get(f"{URL}no-such-task/").status_code == 404
