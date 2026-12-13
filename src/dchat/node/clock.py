"""Injectable clocks (blueprint section 3, testing seams).

Algorithm code asks a ``Clock`` for the time instead of calling ``time`` itself.
Production uses ``time.monotonic()``, which never jumps when the wall clock is
changed. Tests use ``ManualClock`` and move time forward by hand.
"""

from __future__ import annotations

import time
from typing import Protocol


class Clock(Protocol):
    def now(self) -> float: ...


class MonotonicClock:
    def now(self) -> float:
        return time.monotonic()


class ManualClock:
    """A clock for tests: it only moves when ``advance`` is called."""

    def __init__(self, start: float = 0.0) -> None:
        self._t = start

    def now(self) -> float:
        return self._t

    def advance(self, seconds: float) -> None:
        if seconds < 0:
            raise ValueError("clock cannot go backwards")
        self._t += seconds
