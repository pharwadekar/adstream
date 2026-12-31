"""Publish batches of events together with the replay position."""

import json
import time
from collections.abc import Sequence
from dataclasses import asdict, dataclass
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

TRANSACTIONAL_ID = "adstream-replay"
CHECKPOINT_KEY = b"replay"
TIMEOUT_S = 30
MAX_ATTEMPTS = 10
RETRY_DELAY_S = 1.0


@dataclass(frozen=True)
class Checkpoint:
    timeline_id: str
    next_sequence: int


@dataclass(frozen=True)
class Message:
    topic: str
    key: bytes | None
    value: bytes


def encode(value: dict[str, Any]) -> bytes:
    return json.dumps(value, separators=(",", ":")).encode()


def read_checkpoint(bootstrap_servers: str) -> Checkpoint | None:
    """Return the last committed position, or None if there is none."""
    consumer = Consumer(
        {
            "bootstrap.servers": bootstrap_servers,
            "group.id": "adstream-replay-checkpoint",
            "enable.auto.commit": False,
            "enable.partition.eof": True,
            "isolation.level": "read_committed",
        }
    )
    latest = None
    try:
        partition = TopicPartition(topics.REPLAY_CHECKPOINTS, 0, OFFSET_BEGINNING)
        # A running replay keeps adding checkpoints, so the end of the topic may
        # never be reached. Stop at the end as it is now.
        _, end = consumer.get_watermark_offsets(partition, timeout=TIMEOUT_S)
        consumer.assign([partition])
        while True:
            message = consumer.poll(TIMEOUT_S)
            if message is None:
                raise KafkaException(KafkaError(KafkaError._TIMED_OUT, "reading the checkpoint"))
            error = message.error()
            if error is not None:
                if error.code() == KafkaError._PARTITION_EOF:
                    break
                raise KafkaException(error)
            latest = message.value()
            offset = message.offset()
            if offset is not None and offset >= end - 1:
                break
    finally:
        consumer.close()
    return Checkpoint(**json.loads(latest)) if latest else None


class Publisher:
    def __init__(self, producer: Producer) -> None:
        """Take over from any earlier replay and abort its unfinished transaction."""
        self._producer = producer
        producer.init_transactions(TIMEOUT_S)

    def publish(self, messages: Sequence[Message], checkpoint: Checkpoint) -> None:
        """Publish ``messages`` and move to ``checkpoint``, or do neither.

        Temporary failures are retried. ``KafkaException`` means that the
        replay has to be restarted, which is safe.
        """
        position = Message(topics.REPLAY_CHECKPOINTS, CHECKPOINT_KEY, encode(asdict(checkpoint)))
        for attempt in range(1, MAX_ATTEMPTS + 1):
            try:
                self._producer.begin_transaction()
                for message in (*messages, position):
                    self._produce(message)
                self._commit()
                return
            except KafkaException as exception:
                error = exception.args[0]
                if not error.txn_requires_abort() or attempt == MAX_ATTEMPTS:
                    raise
                print(f"retrying batch after: {error.str()}", flush=True)
                self._producer.abort_transaction(TIMEOUT_S)
                time.sleep(RETRY_DELAY_S)

    def _produce(self, message: Message) -> None:
        while True:
            try:
                self._producer.produce(message.topic, message.value, message.key)
                self._producer.poll(0)
                return
            except BufferError:
                # The local queue is full. Wait for deliveries to free space.
                self._producer.poll(0.1)

    def _commit(self) -> None:
        for attempt in range(1, MAX_ATTEMPTS + 1):
            try:
                self._producer.commit_transaction(TIMEOUT_S)
                return
            except KafkaException as exception:
                # A commit can be repeated safely when Kafka says so.
                if not exception.args[0].retriable() or attempt == MAX_ATTEMPTS:
                    raise
                time.sleep(RETRY_DELAY_S)


def connect(bootstrap_servers: str) -> Publisher:
    return Publisher(
        Producer(
            {
                "bootstrap.servers": bootstrap_servers,
                "transactional.id": TRANSACTIONAL_ID,
                "compression.type": "lz4",
                "linger.ms": 5,
            }
        )
    )
