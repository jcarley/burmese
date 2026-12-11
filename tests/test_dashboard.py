"""The Django admin dashboard (burmese.contrib.django) against real workers."""

import os
import signal
import uuid

import pytest
from conftest import needs_celery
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


@needs_celery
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


def get(client, path):
    resp = client.get(f"{URL}{path}")
    assert resp.status_code == 200, resp.status_code
    return resp.content.decode()


def test_queues_workers_and_running_jobs_across_two_workers(admin_client, redis_client, tmp_path):
    from sampleapp.tasks import sleep_for

    slow = [sleep_for.delay(4) for _ in range(6)]
    queues = get(admin_client, "queues/")
    assert "<td>celery</td><td>6</td><td>0</td>" in queues
    assert "No Burmese workers running." in get(admin_client, "workers/")

    workers = [
        start_burmese_worker(extra_args=["-n", f"w{i}@dash"], log_path=tmp_path / f"w{i}.log")
        for i in (1, 2)
    ]
    try:
        listing = get(admin_client, "workers/")
        assert "2 workers" in listing
        assert "w1@dash" in listing and "w2@dash" in listing
        assert "2 (" in listing  # concurrency (processes × threads)

        def both_running():
            running = page(admin_client, "running")
            return "w1@dash" in running and "w2@dash" in running

        wait_for(both_running)
        assert "<td>celery</td><td>2</td><td>2</td>" in get(admin_client, "queues/")

        # A worker killed outright leaves its jobs RUNNING; once its heartbeat
        # expires (simulated: the record is dropped) they are flagged.
        os.killpg(workers[1].pid, signal.SIGKILL)
        workers[1].wait()
        redis_client.delete("burmese:worker:w2@dash")
        wait_for(lambda: "(worker gone)" in page(admin_client, "running"))
        assert "1 worker" in get(admin_client, "workers/")

        # A warm shutdown removes the worker's record once it has drained.
        stop_worker(workers[0], timeout=30)
        assert "No Burmese workers running." in get(admin_client, "workers/")
    finally:
        for w in workers:
            stop_worker(w)
    assert slow[0].id in page(admin_client, "all")


def fail_one(client, tmp_path):
    from sampleapp.tasks import boom

    r = boom.delay("kaboom")
    proc = start_burmese_worker(log_path=tmp_path / "fail.log")
    try:
        wait_for(shows(client, "failed", r.id))
    finally:
        stop_worker(proc)
    return r


def test_retry_and_delete_a_failed_task(admin_client, make_user, redis_client, tmp_path):
    from django.contrib.auth.models import Permission

    r = fail_one(admin_client, tmp_path)
    assert 'value="Retry"' in page(admin_client, "failed")
    detail = get(admin_client, f"{r.id}/")
    assert 'value="Retry"' in detail and 'value="Delete"' in detail

    # Actions are POST only and need change_task, not just view_task.
    assert admin_client.get(f"{URL}{r.id}/retry/").status_code == 405
    viewer = make_user(is_staff=True)
    viewer.user_permissions.add(Permission.objects.get(codename="view_task"))
    from django.test import Client

    view_only = Client()
    view_only.force_login(viewer)
    assert 'value="Retry"' not in get(view_only, f"{r.id}/")
    assert view_only.post(f"{URL}{r.id}/retry/").status_code == 403
    assert view_only.post(f"{URL}{r.id}/delete/").status_code == 403

    # Retry republishes once: a double click finds it no longer failed.
    resp = admin_client.post(f"{URL}{r.id}/retry/", follow=True)
    assert "sent to be retried" in resp.content.decode()
    resp = admin_client.post(f"{URL}{r.id}/retry/", follow=True)
    assert "can&#x27;t be retried" in resp.content.decode()
    assert redis_client.llen("celery") == 1
    assert r.id not in page(admin_client, "failed")
    queued = get(admin_client, f"{r.id}/")
    assert "Queued (last seen)" in queued
    assert 'value="Delete"' not in queued  # actions are for failed tasks only

    # The retry runs (and fails) again.
    proc = start_burmese_worker(log_path=tmp_path / "again.log")
    try:
        wait_for(shows(admin_client, "failed", r.id))
    finally:
        stop_worker(proc)

    resp = admin_client.post(f"{URL}{r.id}/delete/", {"next": f"{URL}?filter=failed"})
    assert resp.status_code == 302 and resp["Location"] == f"{URL}?filter=failed"
    assert admin_client.get(f"{URL}{r.id}/").status_code == 404
    assert r.state == "FAILURE"  # Celery's result is left alone
    resp = admin_client.post(f"{URL}{r.id}/delete/", {"next": "https://evil.example/"})
    assert resp["Location"] == f"{URL}?filter=failed"  # off-site next is ignored


@needs_celery
def test_a_celery_worker_runs_a_dashboard_retry(admin_client, tmp_path):
    r = fail_one(admin_client, tmp_path)
    admin_client.post(f"{URL}{r.id}/retry/")
    proc = start_celery_worker(log_path=tmp_path / "celery.log")
    try:
        wait_for(lambda: "FAILURE (run by a Celery worker)" in get(admin_client, f"{r.id}/"))
    finally:
        stop_worker(proc)
    assert "ValueError: kaboom" in (tmp_path / "celery.log").read_text()  # Celery ran it
