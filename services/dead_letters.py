"""Set invalid events aside, and publish them again once they are valid.

Run with ``uv run python -m services.dead_letters`` to try every event in the
dead letter queue again, for example after a schema was corrected.
"""

import argparse
import json
import time
from collections.abc import Iterator, Sequence
from dataclasses import dataclass
from typing import Any

from confluent_kafka import (
    OFFSET_BEGINNING,
    Consumer,
    KafkaError,
    KafkaException,
    Producer,
    TopicPartition,
)

from contracts import topics
from contracts.events import SCHEMA_VERSION, InvalidEventError, parse
from services.replay.publisher import Message, encode

GROUP_ID = "adstream-dead-letters"
BATCH_LETTERS = 500
TIMEOUT_S = 30


def letter(source: str, reason: str, payload: str, attempts: int = 1) -> Message:
    """Wrap a rejected event in a message for the dead letter queue."""
    value = {
        "schema_version": SCHEMA_VERSION,
        "source": source,
        "reason": reason,
        "payload": payload,
        "failed_at": time.time_ns() // 1_000_000,
        "attempts": attempts,
    }
    return Message(topics.DEAD_LETTER_QUEUE, None, encode(value))


def retry(value: dict[str, Any]) -> Message:
    """Return the event if it is valid now, otherwise an updated letter."""
    try:
        event = parse(value["payload"])
    except InvalidEventError as error:
        return letter(value["source"], str(error), value["payload"], value["attempts"] + 1)
    topic = topics.by_event_type()[event["event_type"]]
    return Message(topic, str(event["user_id"]).encode(), encode(event))


@dataclass
class Result:
    republished: int = 0
    still_invalid: int = 0


def _letters(consumer: Consumer) -> Iterator[tuple[int, dict[str, Any]]]:
    """Yield the offset and content of the letters that are in the queue now."""
    partition = TopicPartition(topics.DEAD_LETTER_QUEUE, 0)
    # Letters that are still invalid go back to the end of the queue. Stopping
    # at the current end keeps them from being tried again in the same run.
    _, end = consumer.get_watermark_offsets(partition, timeout=TIMEOUT_S)
    committed = consumer.committed([partition], timeout=TIMEOUT_S)[0].offset
    partition.offset = committed if committed >= 0 else OFFSET_BEGINNING
    consumer.assign([partition])
    while True:
        message = consumer.poll(TIMEOUT_S)
        if message is None:
            raise KafkaException(KafkaError(KafkaError._TIMED_OUT, "reading dead letters"))
        error = message.error()
        if error is not None:
            if error.code() == KafkaError._PARTITION_EOF:
                return
            raise KafkaException(error)
        offset, value = message.offset(), message.value()
        assert offset is not None
        assert value is not None
        if offset >= end:
            return
        yield offset, json.loads(value)


def reprocess(bootstrap_servers: str) -> Result:
    """Try every letter again. Each letter is moved in a Kafka transaction."""
    producer = Producer({"bootstrap.servers": bootstrap_servers, "transactional.id": GROUP_ID})
    producer.init_transactions(TIMEOUT_S)
    consumer = Consumer(
        {
            "bootstrap.servers": bootstrap_servers,
            "group.id": GROUP_ID,
            "enable.auto.commit": False,
            "enable.partition.eof": True,
            "isolation.level": "read_committed",
        }
    )
    result = Result()

    def move(batch: list[Message], next_offset: int) -> None:
        producer.begin_transaction()
        for message in batch:
            producer.produce(message.topic, message.value, message.key)
        # Consuming the letters is part of the same transaction.
        position = TopicPartition(topics.DEAD_LETTER_QUEUE, 0, next_offset)
        producer.send_offsets_to_transaction(
            [position], consumer.consumer_group_metadata(), TIMEOUT_S
        )
        producer.commit_transaction(TIMEOUT_S)
        returned = sum(message.topic == topics.DEAD_LETTER_QUEUE for message in batch)
        result.still_invalid += returned
        result.republished += len(batch) - returned

    try:
        batch: list[Message] = []
        next_offset = 0
        for offset, value in _letters(consumer):
            batch.append(retry(value))
            next_offset = offset + 1
            if len(batch) >= BATCH_LETTERS:
                move(batch, next_offset)
                batch = []
        if batch:
            move(batch, next_offset)
    finally:
        consumer.close()
    return result


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Try the events in the dead letter queue again.")
    parser.add_argument("--bootstrap-servers", default="127.0.0.1:9092")
    args = parser.parse_args(argv)
    try:
        result = reprocess(args.bootstrap_servers)
    except KafkaException as error:
        print(f"error: {error}")
        return 1
    print(f"republished {result.republished:,}, still invalid {result.still_invalid:,}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
