"""Turn timeline rows into batches and publish them on schedule."""

import time
from collections.abc import Callable, Iterable
from typing import Protocol

from contracts import events, topics
from dataset.timeline import to_event
from services import dead_letters
from services.replay.pacing import Pacer
from services.replay.publisher import Checkpoint, Message, encode
from services.replay.source import Row

BATCH_INTERVAL_S = 0.2
MAX_BATCH_EVENTS = 5000
REPORT_INTERVAL_S = 5.0


class BatchPublisher(Protocol):
    def publish(self, messages: list[Message], checkpoint: Checkpoint) -> None: ...


class Runner:
    def __init__(
        self,
        publisher: BatchPublisher,
        pacer: Pacer,
        timeline_id: str,
        should_stop: Callable[[], bool] = lambda: False,
        clock: Callable[[], float] = time.monotonic,
        sleep: Callable[[float], None] = time.sleep,
    ) -> None:
        self._publisher = publisher
        self._pacer = pacer
        self._timeline_id = timeline_id
        self._should_stop = should_stop
        self._clock = clock
        self._sleep = sleep
        self._topics = topics.by_event_type()
        self._batch: list[Message] = []
        self._batch_deadline = 0.0
        self._last_row: Row | None = None
        self.published = 0
        self.rejected = 0

    def run(self, rows: Iterable[Row]) -> None:
        """Publish ``rows`` until they run out or a stop is requested."""
        started = reported = self._clock()
        for row in rows:
            self._wait_until_due(row)
            if self._should_stop():
                break
            self._add(row)
            now = self._clock()
            if now >= self._batch_deadline or len(self._batch) >= MAX_BATCH_EVENTS:
                self._publish_batch()
            if now - reported >= REPORT_INTERVAL_S:
                reported = now
                self._report(now - started)
        self._publish_batch()
        self._report(self._clock() - started)

    def _wait_until_due(self, row: Row) -> None:
        while (wait := self._pacer.wait_s(row["event_time"])) > 0 and not self._should_stop():
            if self._batch and self._clock() + wait > self._batch_deadline:
                self._publish_batch()
            # Sleep in short steps so that a stop request is noticed quickly.
            self._sleep(min(wait, BATCH_INTERVAL_S))

    def _add(self, row: Row) -> None:
        if not self._batch:
            self._batch_deadline = self._clock() + BATCH_INTERVAL_S
        self._batch.append(self._to_message(row))
        self._last_row = row
        self._pacer.advance()

    def _to_message(self, row: Row) -> Message:
        event = to_event(row, produced_at=time.time_ns() // 1_000_000)
        payload = encode(event)
        try:
            events.validate(event)
        except events.InvalidEventError as error:
            self.rejected += 1
            return dead_letters.letter("replay", str(error), payload.decode())
        return Message(self._topics[event["event_type"]], str(event["user_id"]).encode(), payload)

    def _publish_batch(self) -> None:
        if not self._batch or self._last_row is None:
            return
        checkpoint = Checkpoint(self._timeline_id, self._last_row["sequence"] + 1)
        self._publisher.publish(self._batch, checkpoint)
        self.published += len(self._batch)
        self._batch = []

    def _report(self, elapsed_s: float) -> None:
        if self._last_row is None:
            return
        rate = self.published / elapsed_s if elapsed_s > 0 else 0.0
        invalid = f", {self.rejected:,} of them invalid" if self.rejected else ""
        print(
            f"published {self.published:,} events ({rate:,.0f}/s){invalid}, "
            f"day {self._last_row['event_time'] / 86400:.2f} of the timeline",
            flush=True,
        )
