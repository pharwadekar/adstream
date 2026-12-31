import pytest
from confluent_kafka import Producer
from confluent_kafka.admin import AdminClient, ConfigResource, NewTopic, ResourceType

from contracts import topics as definitions
from tools import topics


def partition_counts(admin: AdminClient) -> dict[str, int]:
    metadata = admin.list_topics(timeout=10)
    return {name: len(topic.partitions) for name, topic in metadata.topics.items()}


def test_topics_match_their_definitions(kafka: str) -> None:
    admin = AdminClient({"bootstrap.servers": kafka})
    counts = partition_counts(admin)
    for topic in definitions.load():
        assert counts[topic.name] == topic.partitions

    resource = ConfigResource(ResourceType.TOPIC, definitions.REPLAY_CHECKPOINTS)
    config = admin.describe_configs([resource])[resource].result(10)
    assert config["cleanup.policy"].value == "compact"


def test_create_is_repeatable(kafka: str, capsys: pytest.CaptureFixture[str]) -> None:
    assert topics.main(["create", "--bootstrap-servers", kafka]) == 0
    assert "already exist" in capsys.readouterr().out


def test_reset_removes_events(kafka: str) -> None:
    producer = Producer({"bootstrap.servers": kafka})
    producer.produce("ad-clicks", b"event", partition=0)
    producer.flush(10)

    assert topics.main(["reset", "--bootstrap-servers", kafka]) == 0

    admin = AdminClient({"bootstrap.servers": kafka})
    assert partition_counts(admin)["ad-clicks"] == 12
    producer.produce("ad-clicks", b"event", partition=0, on_delivery=check_first_offset)
    assert producer.flush(10) == 0


def check_first_offset(error: object, message: object) -> None:
    assert error is None
    assert message.offset() == 0  # type: ignore[attr-defined]


def test_wrong_partition_count_is_reported(kafka: str, capsys: pytest.CaptureFixture[str]) -> None:
    admin = AdminClient({"bootstrap.servers": kafka})
    admin.delete_topics(["ad-clicks"])["ad-clicks"].result(10)
    topics._wait_until(lambda present: "ad-clicks" not in present, admin)
    admin.create_topics([NewTopic("ad-clicks", 3, 1)])["ad-clicks"].result(10)
    topics._wait_until(lambda present: "ad-clicks" in present, admin)

    assert topics.main(["create", "--bootstrap-servers", kafka]) == 1
    assert "ad-clicks has 3 partitions, expected 12" in capsys.readouterr().out
