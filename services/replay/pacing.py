"""Decide when each event should be published."""

import time
from collections.abc import Callable
from dataclasses import dataclass
from typing import Protocol

# After falling further behind than this, for example during a broker outage,
# continue at the normal pace instead of publishing the backlog in a burst.
MAX_LAG_S = 1.0


class Schedule(Protocol):
    def offset(self, index: int, event_time: int) -> float:
        """Return the seconds between the start and the moment an event is due."""


@dataclass(frozen=True)
class FixedRate:
    """Publish a constant number of events per second."""

    events_per_s: float

    def offset(self, index: int, event_time: int) -> float:
        return index / self.events_per_s


@dataclass
class SpeedUp:
    """Keep the original gaps between events, divided by ``factor``."""

    factor: float
    first_event_time: int | None = None

    def offset(self, index: int, event_time: int) -> float:
        if self.first_event_time is None:
            self.first_event_time = event_time
        return (event_time - self.first_event_time) / self.factor


class Pacer:
    def __init__(self, schedule: Schedule, clock: Callable[[], float] = time.monotonic) -> None:
        self._schedule = schedule
        self._clock = clock
        self._start: float | None = None
        self._index = 0

    def wait_s(self, event_time: int) -> float:
        """Return how long to wait before the next event is due. 0 means now."""
        now = self._clock()
        if self._start is None:
            self._start = now
        due = self._start + self._schedule.offset(self._index, event_time)
        if now - due > MAX_LAG_S:
            self._start += now - due
            return 0.0
        return max(0.0, due - now)

    def advance(self) -> None:
        """Move on to the event after the current one."""
        self._index += 1
