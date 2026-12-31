import json
from collections.abc import Callable
from pathlib import Path
from typing import Any

import pytest
from confluent_kafka import KafkaError, KafkaException

from contracts.events import InvalidEventError
from services.replay import publisher as pub
from services.replay.pacing import FixedRate, Pacer, SpeedUp
from services.replay.runner import MAX_BATCH_EVENTS, Runner
from services.replay.source import Row, SourceError, Timeline
from tests.unit.conftest import RawRow, WriteRaw
from tests.unit.test_timeline import build


class FakeTime:
    def __init__(self) -> None:
        self.now = 100.0

    def clock(self) -> float:
        return self.now

    def sleep(self, seconds: float) -> None:
        self.now += seconds


class RecordingPublisher:
    """Remembers each batch and when it was published."""

    def __init__(self, time: FakeTime) -> None:
        self._time = time
        self.batches: list[tuple[float, list[pub.Message], pub.Checkpoint]] = []

    def publish(self, messages: list[pub.Message], checkpoint: pub.Checkpoint) -> None:
        self.batches.append((self._time.now - 100.0, list(messages), checkpoint))

    @property
    def event_ids(self) -> list[str]:
        return [json.loads(m.value)["event_id"] for _, batch, _ in self.batches for m in batch]


def click(sequence: int, event_time: int | None = None) -> Row:
    return {
        "sequence": sequence,
        "event_id": f"c-{sequence}",
        "event_type": "click",
        "event_time": sequence if event_time is None else event_time,
        "user_id": 1,
        "campaign_id": 10,
        "impression_id": sequence,
    }


@pytest.fixture
def fake_time() -> FakeTime:
    return FakeTime()


@pytest.fixture
def recorder(fake_time: FakeTime) -> RecordingPublisher:
    return RecordingPublisher(fake_time)


def test_fixed_rate(fake_time: FakeTime, recorder: RecordingPublisher) -> None:
    pacer = Pacer(FixedRate(100), fake_time.clock)
    runner = Runner(recorder, pacer, "t", clock=fake_time.clock, sleep=fake_time.sleep)

    runner.run(click(i) for i in range(1000))

    assert recorder.event_ids == [f"c-{i}" for i in range(1000)]
    assert fake_time.now - 100 == pytest.approx(9.99, abs=0.05)
    for published_at, _, checkpoint in recorder.batches:
        # Events are never early and at most about one batch interval late.
        assert (checkpoint.next_sequence - 1) / 100 == pytest.approx(published_at, abs=0.25)


def test_speed_up_keeps_gaps(fake_time: FakeTime, recorder: RecordingPublisher) -> None:
    pacer = Pacer(SpeedUp(60), fake_time.clock)
    runner = Runner(recorder, pacer, "t", clock=fake_time.clock, sleep=fake_time.sleep)

    # The replay may start anywhere, so only differences between times matter.
    runner.run([click(5, 5000), click(6, 5060), click(7, 5660)])

    assert [round(at, 2) for at, _, _ in recorder.batches] == pytest.approx([0, 1, 11], abs=0.01)


def test_no_burst_after_an_outage(fake_time: FakeTime) -> None:
    pacer = Pacer(FixedRate(10), fake_time.clock)
    assert pacer.wait_s(0) == 0
    pacer.advance()

    fake_time.now += 60

    assert pacer.wait_s(0) == 0
    pacer.advance()
    assert pacer.wait_s(0) == pytest.approx(0.1)


def test_batch_size_is_limited(fake_time: FakeTime, recorder: RecordingPublisher) -> None:
    pacer = Pacer(FixedRate(1e9), fake_time.clock)
    runner = Runner(recorder, pacer, "t", clock=fake_time.clock, sleep=fake_time.sleep)

    runner.run(click(i) for i in range(MAX_BATCH_EVENTS + 1))

    assert [len(batch) for _, batch, _ in recorder.batches] == [MAX_BATCH_EVENTS, 1]


def test_stop_publishes_the_started_batch(
    fake_time: FakeTime, recorder: RecordingPublisher
) -> None:
    pacer = Pacer(FixedRate(10), fake_time.clock)
    runner = Runner(
        recorder,
        pacer,
        "t",
        should_stop=lambda: fake_time.now >= 101,
        clock=fake_time.clock,
        sleep=fake_time.sleep,
    )

    runner.run(click(i) for i in range(1000))

    assert 9 <= runner.published <= 11
    assert recorder.batches[-1][2] == pub.Checkpoint("t", runner.published)


def test_messages_go_to_the_topic_of_their_type(
    fake_time: FakeTime, recorder: RecordingPublisher
) -> None:
    Runner(recorder, Pacer(FixedRate(10), fake_time.clock), "t").run([click(0)])

    message = recorder.batches[0][1][0]
    assert (message.topic, message.key) == ("ad-clicks", b"1")


def test_invalid_event_is_not_published(fake_time: FakeTime, recorder: RecordingPublisher) -> None:
    runner = Runner(recorder, Pacer(FixedRate(10), fake_time.clock), "t")

    with pytest.raises(InvalidEventError):
        runner.run([click(0) | {"user_id": -1}])
    assert recorder.batches == []


def test_timeline_reads_from_any_position(
    write_raw: WriteRaw, raw_rows: list[RawRow], tmp_path: Path
) -> None:
    expected = build(write_raw(raw_rows), tmp_path / "t.parquet")
    timeline = Timeline(tmp_path / "t.parquet")

    assert timeline.total == len(expected) == 12
    assert list(timeline.rows(0)) == expected
    assert list(timeline.rows(7)) == expected[7:]
    assert list(timeline.rows(12)) == []


def test_missing_timeline(tmp_path: Path) -> None:
    with pytest.raises(SourceError, match=r"dataset\.timeline"):
        Timeline(tmp_path / "missing.parquet")


def abortable() -> KafkaException:
    return KafkaException(KafkaError(KafkaError._TIMED_OUT, "abort", txn_requires_abort=True))


def retriable() -> KafkaException:
    return KafkaException(KafkaError(KafkaError._TIMED_OUT, "retry", retriable=True))


def fatal() -> KafkaException:
    return KafkaException(KafkaError(KafkaError._FENCED, "fenced", fatal=True))


class FakeProducer:
    """Applies transactions to ``log`` and fails where the test asks for it."""

    def __init__(self, commit_errors: list[KafkaException], full_queue: int = 0) -> None:
        self.log: list[tuple[str, bytes]] = []
        self.aborted = 0
        self._errors = commit_errors
        self._full_queue = full_queue
        self._open: list[tuple[str, bytes]] = []

    def init_transactions(self, timeout: float) -> None:
        pass

    def begin_transaction(self) -> None:
        assert self._open == []

    def produce(self, topic: str, value: bytes, key: bytes | None) -> None:
        if self._full_queue:
            self._full_queue -= 1
            raise BufferError
        self._open.append((topic, value))

    def poll(self, timeout: float) -> int:
        return 0

    def commit_transaction(self, timeout: float) -> None:
        if self._errors:
            raise self._errors.pop(0)
        self.log += self._open
        self._open = []

    def abort_transaction(self, timeout: float) -> None:
        self.aborted += 1
        self._open = []


@pytest.fixture
def no_delay(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr("services.replay.publisher.RETRY_DELAY_S", 0)


def publish(producer: Any) -> None:
    messages = [pub.Message("ad-clicks", b"1", b"a"), pub.Message("ad-clicks", b"1", b"b")]
    pub.Publisher(producer).publish(messages, pub.Checkpoint("t", 2))


@pytest.mark.usefixtures("no_delay")
@pytest.mark.parametrize(
    ("errors", "aborted"),
    [([], 0), ([retriable], 0), ([abortable], 1), ([retriable, abortable, retriable], 1)],
)
def test_batch_is_published_once(errors: list[Callable[[], KafkaException]], aborted: int) -> None:
    producer = FakeProducer([error() for error in errors], full_queue=1)

    publish(producer)

    assert producer.aborted == aborted
    assert producer.log == [
        ("ad-clicks", b"a"),
        ("ad-clicks", b"b"),
        ("replay-checkpoints", b'{"timeline_id":"t","next_sequence":2}'),
    ]


@pytest.mark.usefixtures("no_delay")
@pytest.mark.parametrize("error", [abortable, retriable, fatal])
def test_lasting_failure_is_raised(error: Callable[[], KafkaException]) -> None:
    producer = FakeProducer([error() for _ in range(pub.MAX_ATTEMPTS)])

    with pytest.raises(KafkaException):
        publish(producer)
    assert producer.log == []
