import json
from pathlib import Path

import pytest
from jsonschema import Draft202012Validator

from contracts import events
from services import dead_letters
from services.replay.pacing import FixedRate, Pacer
from services.replay.publisher import Checkpoint
from services.replay.runner import Runner
from tests.unit.test_contracts import EVENTS
from tests.unit.test_replay import FakeTime, RecordingPublisher, click

SCHEMA = json.loads(
    (Path(events.__file__).parent / "dead_letter.v1.json").read_text(encoding="utf-8")
)


@pytest.mark.parametrize(
    ("payload", "reason"),
    [
        ("{not json", "not valid JSON"),
        ("[1, 2]", "not a JSON object"),
        ('{"event_type": "view"}', "unknown event_type"),
        (json.dumps(EVENTS["click"] | {"user_id": -1}), "user_id"),
    ],
)
def test_invalid_letter_goes_back_with_a_new_reason(payload: str, reason: str) -> None:
    first = json.loads(dead_letters.letter("replay", "old reason", payload).value)

    message = dead_letters.retry(first)

    value = json.loads(message.value)
    Draft202012Validator(SCHEMA).validate(value)
    assert message.topic == "dead-letter-queue"
    assert reason in value["reason"]
    assert (value["payload"], value["attempts"]) == (payload, 2)


@pytest.mark.parametrize("event_type", events.EVENT_TYPES)
def test_valid_letter_returns_to_its_topic(event_type: str) -> None:
    event = EVENTS[event_type]
    value = json.loads(dead_letters.letter("replay", "old reason", json.dumps(event)).value)

    message = dead_letters.retry(value)

    assert (message.topic, message.key) == (f"ad-{event_type}s", b"1")
    assert json.loads(message.value) == event


def test_replay_continues_after_an_invalid_event() -> None:
    fake_time = FakeTime()
    recorder = RecordingPublisher(fake_time)
    pacer = Pacer(FixedRate(1e6), fake_time.clock)
    runner = Runner(recorder, pacer, "t", clock=fake_time.clock, sleep=fake_time.sleep)

    runner.run([click(0), click(1) | {"user_id": -1}, click(2) | {"event_type": "view"}, click(3)])

    messages = [message for _, batch, _ in recorder.batches for message in batch]
    assert [m.topic for m in messages] == [
        "ad-clicks",
        "dead-letter-queue",
        "dead-letter-queue",
        "ad-clicks",
    ]
    rejected = json.loads(messages[1].value)
    Draft202012Validator(SCHEMA).validate(rejected)
    assert rejected["source"] == "replay"
    assert json.loads(rejected["payload"])["event_id"] == "c-1"
    # The position moves past invalid events, so they are not sent again.
    assert recorder.batches[-1][2] == Checkpoint("t", 4)
    assert (runner.published, runner.rejected) == (4, 2)
