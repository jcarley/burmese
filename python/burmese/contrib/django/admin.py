from __future__ import annotations

from urllib.parse import urlencode

from django.contrib import admin, messages
from django.core.exceptions import PermissionDenied
from django.http import Http404, HttpResponseRedirect
from django.template.response import TemplateResponse
from django.urls import path, reverse
from django.utils.decorators import method_decorator
from django.utils.http import url_has_allowed_host_and_scheme
from django.views.decorators.http import require_POST

from .dashboard import get_dashboard, prepare, prepare_worker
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
    """Task, queue and worker views; the default change/add/delete views are not routed.

    Viewing needs ``burmese.view_task``; retrying and deleting a task need
    ``burmese.change_task`` (Django's own ``has_change_permission``).
    """

    def has_add_permission(self, request):
        return False

    def has_delete_permission(self, request, obj=None):
        return False

    def get_urls(self):
        view = self.admin_site.admin_view
        return [
            path("", view(self.list_view), name="burmese_task_changelist"),
            path("queues/", view(self.queues_view), name="burmese_queues"),
            path("workers/", view(self.workers_view), name="burmese_workers"),
            path("<str:task_id>/retry/", view(self.retry_view), name="burmese_task_retry"),
            path("<str:task_id>/delete/", view(self.delete_view), name="burmese_task_delete"),
            path("<str:task_id>/", view(self.detail_view), name="burmese_task_change"),
        ]

    def _context(self, request, title, nav="tasks"):
        # admin_view only checks is_staff; the model permission is checked here.
        if not self.has_view_permission(request):
            raise PermissionDenied
        return {
            **self.admin_site.each_context(request),
            "opts": self.opts,
            "title": title,
            "nav": nav,
            "can_change": self.has_change_permission(request),
        }

    def _read(self, context, call):
        """``call()``'s result, or ``None`` with the error in ``context``."""
        try:
            return call()
        except (RuntimeError, ValueError) as e:
            context["error"] = str(e)
            return None

    def queues_view(self, request):
        context = self._context(request, "Queues", nav="queues")
        context["queues"] = self._read(context, lambda: get_dashboard().queues()) or []
        return TemplateResponse(request, "admin/burmese/queue_list.html", context)

    def workers_view(self, request):
        context = self._context(request, "Workers", nav="workers")
        workers = self._read(context, lambda: get_dashboard().workers()) or []
        context["workers"] = [prepare_worker(w) for w in workers]
        return TemplateResponse(request, "admin/burmese/worker_list.html", context)

    def _act(self, request, default_next, act):
        if not (self.has_view_permission(request) and self.has_change_permission(request)):
            raise PermissionDenied
        try:
            act(get_dashboard())
        except (RuntimeError, ValueError) as e:
            messages.error(request, str(e))
        nxt = request.POST.get("next", "")
        if not url_has_allowed_host_and_scheme(nxt, {request.get_host()}, request.is_secure()):
            nxt = default_next
        return HttpResponseRedirect(nxt)

    @method_decorator(require_POST)
    def retry_view(self, request, task_id):
        def act(dashboard):
            if dashboard.retry(task_id):
                messages.success(request, f"Task {task_id} sent to be retried.")
            else:
                messages.warning(request, f"Task {task_id} can't be retried (no longer failed).")

        detail = reverse("admin:burmese_task_change", args=[task_id])
        return self._act(request, detail, act)

    @method_decorator(require_POST)
    def delete_view(self, request, task_id):
        def act(dashboard):
            if dashboard.delete(task_id):
                messages.success(request, f"Task {task_id} deleted.")
            else:
                messages.warning(request, f"Task {task_id} was already gone.")

        failed = reverse("admin:burmese_task_changelist") + "?filter=failed"
        return self._act(request, failed, act)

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
            here=request.get_full_path(),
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
