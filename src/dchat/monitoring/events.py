"""A bounded, in-memory list of recent node events.

The dashboard reads this through ``GET /events``. The events are the node's own log
lines that carry an event name (see ``NodeLogger``). Each has a number, so a reader can
ask only for events newer than the last one it saw. The numbers start again at 1 when
the node restarts; ``run`` changes then, so a reader notices.
"""

from __future__ import annotations

import time
import uuid
from collections import deque
from dataclasses import dataclass, field
from typing import Any


@dataclass(frozen=True)
class NodeEvent:
    number: int
    ts: float
    kind: str
    detail: dict[str, Any] = field(default_factory=dict)


class EventLog:
    def __init__(self, max_events: int = 500) -> None:
        self._events: deque[NodeEvent] = deque(maxlen=max_events)
        self._next = 1
        self.run = uuid.uuid4().hex[:12]  # a new value every time the node starts

    def add(self, kind: str, **detail: Any) -> NodeEvent:
        event = NodeEvent(self._next, time.time(), kind, detail)
        self._next += 1
        self._events.append(event)
        return event

    def after(self, number: int) -> list[NodeEvent]:
        """Every kept event with a number higher than ``number``, oldest first."""
        return [e for e in self._events if e.number > number]

    def __len__(self) -> int:
        return len(self._events)
