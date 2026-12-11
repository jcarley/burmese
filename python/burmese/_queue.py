"""``burmese.Queue``: a named queue for ``task_queues`` (kombu's ``Queue``, by name only)."""

from __future__ import annotations

from typing import Any


class Queue:
    """A queue. On Redis only its name matters: it is the list's key."""

    def __init__(self, name: str = "", exchange: Any = None, routing_key: str | None = None, **kwargs: Any):
        self.name = name
        self.exchange = exchange
        self.routing_key = routing_key or name
        self.options = kwargs

    def __repr__(self) -> str:
        return f"<Queue {self.name}>"

    def __eq__(self, other: object) -> bool:
        return isinstance(other, Queue) and other.name == self.name

    def __hash__(self) -> int:
        return hash(self.name)
