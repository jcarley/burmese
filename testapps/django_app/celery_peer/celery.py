import os

from celery import Celery
from kombu import Queue

os.environ.setdefault("DJANGO_SETTINGS_MODULE", "proj.settings")

app = Celery("celery_peer", include=["celery_peer.tasks"])
app.config_from_object("django.conf:settings", namespace="CELERY")
# The settings name queues with burmese.Queue; Celery needs kombu's.
if app.conf.task_queues:
    app.conf.task_queues = [Queue(getattr(q, "name", q)) for q in app.conf.task_queues]
