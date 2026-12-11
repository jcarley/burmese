"""Task results (``celery.result``)."""

from __future__ import annotations

from typing import Any

from burmese import states


class AsyncResult:
    """A task's result, read from the result backend."""

    def __init__(self, id: str, app: Any = None, **kwargs: Any):  # noqa: A002 - Celery's name
        from burmese._state import get_current_app

        self.id = id
        self.app = app or get_current_app()

    @property
    def task_id(self) -> str:
        return self.id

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
