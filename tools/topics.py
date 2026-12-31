"""Create or reset the Kafka topics defined in ``contracts/topics.yaml``.

Run with ``uv run python -m tools.topics create``. ``reset`` deletes all events
in these topics, including the replay position, and creates them again.
"""

import argparse
import time
from collections.abc import Callable, Sequence

from confluent_kafka import KafkaException
from confluent_kafka.admin import AdminClient, NewTopic

from contracts import topics

DEFAULT_BOOTSTRAP = "localhost:9092"
TIMEOUT_S = 30


class TopicError(Exception):
    """The topics on the broker do not match their definitions."""


def _existing(admin: AdminClient) -> dict[str, int]:
    """Return the partition count of every topic on the broker."""
    metadata = admin.list_topics(timeout=TIMEOUT_S)
    return {name: len(topic.partitions) for name, topic in metadata.topics.items()}


def _wait_until(done: Callable[[set[str]], bool], admin: AdminClient) -> None:
    """Wait for a change to show up in the broker's topic list, which lags behind."""
    deadline = time.monotonic() + TIMEOUT_S
    while not done(set(_existing(admin))):
        if time.monotonic() > deadline:
            raise TopicError("the broker did not apply the change in time, run the command again")
        time.sleep(0.2)


def create(admin: AdminClient) -> list[str]:
    """Create missing topics and return their names."""
    existing = _existing(admin)
    missing = []
    for topic in topics.load():
        if topic.name not in existing:
            missing.append(topic)
        elif existing[topic.name] != topic.partitions:
            # Adding partitions would move users to other partitions.
            raise TopicError(
                f"{topic.name} has {existing[topic.name]} partitions, expected "
                f"{topic.partitions}. Run the reset command to recreate it."
            )
    if not missing:
        return []

    futures = admin.create_topics(
        [
            NewTopic(t.name, num_partitions=t.partitions, replication_factor=1, config=t.config)
            for t in missing
        ]
    )
    for future in futures.values():
        future.result(TIMEOUT_S)
    created = [topic.name for topic in missing]
    _wait_until(lambda present: present.issuperset(created), admin)
    return created


def reset(admin: AdminClient) -> list[str]:
    """Delete the defined topics, then create them again."""
    names = {topic.name for topic in topics.load()}
    present = sorted(names & set(_existing(admin)))
    if present:
        for future in admin.delete_topics(present).values():
            future.result(TIMEOUT_S)
        _wait_until(names.isdisjoint, admin)
    return create(admin)


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Manage the AdStream Kafka topics.")
    parser.add_argument("command", choices=["create", "reset"])
    parser.add_argument("--bootstrap-servers", default=DEFAULT_BOOTSTRAP)
    args = parser.parse_args(argv)

    admin = AdminClient({"bootstrap.servers": args.bootstrap_servers})
    try:
        created = create(admin) if args.command == "create" else reset(admin)
    except (KafkaException, TopicError) as error:
        print(f"error: {error}")
        return 1
    print(f"created: {', '.join(created)}" if created else "all topics already exist")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
