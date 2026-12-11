from django.db import models


class Task(models.Model):
    """No table: the admin entry and the ``burmese.view_task`` and
    ``burmese.change_task`` (retry and delete tasks) permissions.

    Task data lives in Redis; the admin views read it through ``burmese._native``.
    """

    class Meta:
        managed = False
        default_permissions = ("view", "change")
