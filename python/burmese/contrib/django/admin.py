from __future__ import annotations

from urllib.parse import urlencode

from django.contrib import admin
from django.core.exceptions import PermissionDenied
from django.http import Http404
from django.template.response import TemplateResponse
from django.urls import path

from .dashboard import get_dashboard, prepare
from .models import Task

PER_PAGE = 50
FILTERS = [
    ("all", "All"),
    ("queued", "Queued"),
    ("scheduled", "Scheduled"),
    ("running", "Running"),
    ("succeeded", "Succeeded"),
    ("failed", "Failed"),
    ("retried", "Retried"),
    ("revoked", "Revoked"),
]


@admin.register(Task)
class TaskAdmin(admin.ModelAdmin):
    """Read-only task views; the default change/add/delete views are not routed."""

    def has_add_permission(self, request):
        return False

    def has_change_permission(self, request, obj=None):
        return False

    def has_delete_permission(self, request, obj=None):
        return False

    def get_urls(self):
        view = self.admin_site.admin_view
        return [
            path("", view(self.list_view), name="burmese_task_changelist"),
            path("<str:task_id>/", view(self.detail_view), name="burmese_task_change"),
        ]

    def _context(self, request, title):
        # admin_view only checks is_staff; the model permission is checked here.
        if not self.has_view_permission(request):
            raise PermissionDenied
        return {**self.admin_site.each_context(request), "opts": self.opts, "title": title}

    def list_view(self, request):
        context = self._context(request, "Tasks")
        current = request.GET.get("filter", "all")
        if current not in dict(FILTERS):
            current = "all"
        try:
            # Capped: a huge page number would overflow the offset in Rust.
            page = min(max(1, int(request.GET.get("page", 1))), 100_000)
        except ValueError:
            page = 1
        poll = request.GET.get("poll") == "1"

        def query(**changes):
            q = {"filter": current, "page": page, "poll": "1" if poll else "", **changes}
            return "?" + urlencode({k: v for k, v in q.items() if v not in ("", 1, None)})

        error, total, rows = None, 0, []
        try:
            result = get_dashboard().tasks(current, (page - 1) * PER_PAGE, PER_PAGE)
            total, rows = result["total"], [prepare(r) for r in result["tasks"]]
        except (RuntimeError, ValueError) as e:
            error = str(e)
        context.update(
            filters=[(name, title, query(filter=name, page=1)) for name, title in FILTERS],
            current=current,
            rows=rows,
            total=total,
            error=error,
            poll=poll,
            poll_url=query(poll="" if poll else "1"),
            page=page,
            prev_url=query(page=page - 1) if page > 1 else None,
            next_url=query(page=page + 1) if page * PER_PAGE < total else None,
        )
        return TemplateResponse(request, "admin/burmese/task_list.html", context)

    def detail_view(self, request, task_id):
        context = self._context(request, f"Task {task_id}")
        try:
            row = get_dashboard().task(task_id)
        except (RuntimeError, ValueError) as e:
            context["error"] = str(e)
            return TemplateResponse(request, "admin/burmese/task_detail.html", context)
        if row is None:
            raise Http404("No record of this task (records expire with result_expires).")
        context["task"] = prepare(row)
        return TemplateResponse(request, "admin/burmese/task_detail.html", context)
