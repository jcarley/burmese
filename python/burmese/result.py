"""Task results (``celery.result``)."""

from __future__ import annotations

from typing import Any

from burmese import states


E_WOULDBLOCK = """\
Never call result.get() within a task!
See https://docs.celeryq.dev/en/latest/userguide/tasks.html\
#avoid-launching-synchronous-subtasks
"""
E_NO_BACKEND = "No result backend is configured.\nPlease see the documentation for more information."


def assert_will_not_block() -> None:
    from burmese._state import task_join_will_block

    if task_join_will_block():
        raise RuntimeError(E_WOULDBLOCK)


class AsyncResult:
    """A task's result, read from the result backend (Redis) through Rust."""

    def __init__(self, id: str, app: Any = None, **kwargs: Any):  # noqa: A002 - Celery's name
        from burmese._state import get_current_app

        self.id = id
        self.app = app or get_current_app()
        self._cache: dict | None = None

    @property
    def task_id(self) -> str:
        return self.id

    # -- reading -------------------------------------------------------
    def _client(self) -> Any:
        if not self.app.conf.result_backend:
            raise NotImplementedError(E_NO_BACKEND)
        return self.app.client

    def _meta(self) -> dict:
        if self._cache is not None:
            return self._cache
        meta = self._client().get(self.id) or {"status": states.PENDING, "result": None}
        if meta.get("status") in states.READY_STATES:
            self._cache = meta  # a ready result never changes
        return meta

    def _value(self, meta: dict) -> Any:
        """The result, an exception rebuilt once per stored meta (as Celery decodes it once)."""
        if "_value" not in meta:
            value = meta.get("result")
            if meta.get("status") in states.EXCEPTION_STATES:
                from burmese._wire import exception_from_wire

                value = exception_from_wire(value)
            meta["_value"] = value
        return meta["_value"]

    def get(
        self,
        timeout: float | None = None,
        propagate: bool = True,
        interval: float = 0.5,
        disable_sync_subtasks: bool = True,
        **kwargs: Any,
    ) -> Any:
        """Wait for the task to be ready and return its result (or raise its exception)."""
        if disable_sync_subtasks:
            assert_will_not_block()
        meta = self._cache
        if meta is None:
            meta = self._client().wait(self.id, timeout)
            if meta is None:
                from burmese.exceptions import TimeoutError

                raise TimeoutError("The operation timed out.")
            self._cache = meta
        value = self._value(meta)
        if propagate and meta.get("status") in states.PROPAGATE_STATES:
            raise value
        return value

    wait = get

    def ready(self) -> bool:
        return self.state in states.READY_STATES

    def successful(self) -> bool:
        return self.state == states.SUCCESS

    def failed(self) -> bool:
        return self.state == states.FAILURE

    def forget(self) -> None:
        self._cache = None

    @property
    def state(self) -> str:
        return self._meta().get("status") or states.PENDING

    status = state

    @property
    def result(self) -> Any:
        return self._value(self._meta())

    info = result

    @property
    def traceback(self) -> str | None:
        return self._meta().get("traceback")

    @property
    def date_done(self) -> Any:
        return self._meta().get("date_done")

    def __eq__(self, other: object) -> bool:
        if isinstance(other, AsyncResult):
            return other.id == self.id
        if isinstance(other, str):
            return other == self.id
        return NotImplemented

    def __hash__(self) -> int:
        return hash(self.id)

    def __repr__(self) -> str:
        return f"<{type(self).__name__}: {self.id}>"


class EagerResult(AsyncResult):
    """The result of a task run in this process (``apply()``, eager mode)."""

    def __init__(self, id: str, ret_value: Any, state: str, traceback: str | None = None, **kwargs: Any):  # noqa: A002
        self.id = id
        self.app = kwargs.get("app")
        self._result = ret_value
        self._state = state
        self._traceback = traceback

    def ready(self) -> bool:
        return True

    def successful(self) -> bool:
        return self._state == states.SUCCESS

    def failed(self) -> bool:
        return self._state == states.FAILURE

    def get(self, timeout: float | None = None, propagate: bool = True, **kwargs: Any) -> Any:
        if self.successful():
            return self.result
        if self._state in states.PROPAGATE_STATES and propagate:
            raise self.result if isinstance(self.result, BaseException) else Exception(self.result)
        return self.result

    wait = get

    @property
    def result(self) -> Any:
        return self._result

    info = result

    @property
    def state(self) -> str:
        return self._state

    status = state

    @property
    def traceback(self) -> str | None:
        return self._traceback
