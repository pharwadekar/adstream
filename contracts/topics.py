"""Load the Kafka topic definitions."""

from dataclasses import dataclass, field
from pathlib import Path

import yaml

from contracts.events import EVENT_TYPES

DEFINITIONS = Path(__file__).with_name("topics.yaml")
DEAD_LETTER_QUEUE = "dead-letter-queue"
REPLAY_CHECKPOINTS = "replay-checkpoints"


@dataclass(frozen=True)
class Topic:
    name: str
    partitions: int
    event: str | None = None
    config: dict[str, str] = field(default_factory=dict)


class InvalidTopicsError(ValueError):
    """The topic definitions are inconsistent."""


def check(topics: list[Topic]) -> None:
    """Raise ``InvalidTopicsError`` if the definitions break a rule."""
    names = [topic.name for topic in topics]
    if len(set(names)) != len(names):
        raise InvalidTopicsError("a topic is defined twice")
    missing = {DEAD_LETTER_QUEUE, REPLAY_CHECKPOINTS} - set(names)
    if missing:
        raise InvalidTopicsError(f"missing topics: {sorted(missing)}")

    event_topics = [topic for topic in topics if topic.event is not None]
    if sorted(str(topic.event) for topic in event_topics) != sorted(EVENT_TYPES):
        raise InvalidTopicsError("every event type needs exactly one topic")
    if len({topic.partitions for topic in event_topics}) != 1:
        raise InvalidTopicsError("event topics must have the same number of partitions")


def load(path: Path = DEFINITIONS) -> list[Topic]:
    definitions = yaml.safe_load(path.read_text(encoding="utf-8"))
    topics = [Topic(**topic) for topic in definitions["topics"]]
    check(topics)
    return topics


def by_event_type() -> dict[str, str]:
    """Return the topic name for each event type."""
    return {topic.event: topic.name for topic in load() if topic.event is not None}
