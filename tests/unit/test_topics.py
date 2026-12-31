from dataclasses import replace

import pytest

from contracts import events, topics


def test_every_event_type_has_a_topic() -> None:
    assert set(topics.by_event_type()) == set(events.EVENT_TYPES)


def test_duplicate_topic_is_rejected() -> None:
    defined = topics.load()

    with pytest.raises(topics.InvalidTopicsError, match="defined twice"):
        topics.check([*defined, defined[0]])


@pytest.mark.parametrize("name", [topics.DEAD_LETTER_QUEUE, topics.REPLAY_CHECKPOINTS])
def test_required_topics(name: str) -> None:
    with pytest.raises(topics.InvalidTopicsError, match=name):
        topics.check([topic for topic in topics.load() if topic.name != name])


def test_event_without_topic_is_rejected() -> None:
    with pytest.raises(topics.InvalidTopicsError, match="exactly one topic"):
        topics.check([topic for topic in topics.load() if topic.event != "click"])


def test_event_topics_must_share_a_partition_count() -> None:
    changed = [
        replace(topic, partitions=6) if topic.event == "click" else topic for topic in topics.load()
    ]

    with pytest.raises(topics.InvalidTopicsError, match="same number of partitions"):
        topics.check(changed)
