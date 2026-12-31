import json
import subprocess
import sys
import time
from pathlib import Path
from typing import Any

import duckdb
import pytest
from confluent_kafka import OFFSET_BEGINNING, Consumer, KafkaError, TopicPartition

from contracts import topics
from services.replay import __main__ as replay
from services.replay.publisher import read_checkpoint
from tests.unit.conftest import RawRow, WriteRaw, write_raw  # noqa: F401
from tests.unit.test_timeline import build

EVENTS = 6000

Event = dict[str, Any]


def consume(bootstrap: str, topic: str) -> list[tuple[int, Event]]:
    """Return the partition and value of every committed message in ``topic``."""
    consumer = Consumer(
        {
            "bootstrap.servers": bootstrap,
            "group.id": "test",
            "enable.auto.commit": False,
            "enable.partition.eof": True,
            "isolation.level": "read_committed",
        }
    )
    partitions = next(t.partitions for t in topics.load() if t.name == topic)
    consumer.assign([TopicPartition(topic, p, OFFSET_BEGINNING) for p in range(partitions)])
    messages = []
    remaining = partitions
    while remaining:
        message = consumer.poll(20)
        assert message is not None
        error = message.error()
        if error is None:
            value, partition = message.value(), message.partition()
            assert value is not None
            assert partition is not None
            messages.append((partition, json.loads(value)))
        else:
            assert error.code() == KafkaError._PARTITION_EOF
            remaining -= 1
    consumer.close()
    return messages


@pytest.fixture
def timeline(write_raw: WriteRaw, tmp_path: Path) -> Path:  # noqa: F811
    """A timeline with 5000 impressions and 1000 clicks from 50 users."""
    rows: list[RawRow] = [
        {"timestamp": i, "uid": i % 50, "campaign": i % 7, "click": int(i % 5 == 0)}
        for i in range(5000)
    ]
    path = tmp_path / "timeline.parquet"
    assert len(build(write_raw(rows), path)) == EVENTS
    return path


def assert_matches_timeline(bootstrap: str, path: Path) -> None:
    """Check that consumers see every event once, in order for each user."""
    for event_type, topic in topics.by_event_type().items():
        expected: dict[int, list[str]] = {}
        for user_id, event_id in duckdb.execute(
            "SELECT user_id, event_id FROM read_parquet(?) WHERE event_type = ? ORDER BY sequence",
            [str(path), event_type],
        ).fetchall():
            expected.setdefault(user_id, []).append(event_id)

        actual: dict[int, list[str]] = {}
        partitions: dict[int, set[int]] = {}
        for partition, event in consume(bootstrap, topic):
            actual.setdefault(event["user_id"], []).append(event["event_id"])
            partitions.setdefault(event["user_id"], set()).add(partition)
        assert actual == expected
        assert all(len(used) == 1 for used in partitions.values())


def run(bootstrap: str, timeline: Path, *args: str) -> int:
    common = ["--bootstrap-servers", bootstrap, "--timeline", str(timeline)]
    return replay.main([*common, *args])


def test_replay_in_several_runs(
    kafka: str, timeline: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    assert read_checkpoint(kafka) is None

    assert run(kafka, timeline, "--rate", "1000000", "--limit", "1234") == 0
    checkpoint = read_checkpoint(kafka)
    assert checkpoint is not None
    assert checkpoint.next_sequence == 1234

    assert run(kafka, timeline, "--speed", "100000", "--limit", "1000") == 0
    assert run(kafka, timeline, "--rate", "1000000") == 0
    assert_matches_timeline(kafka, timeline)

    assert run(kafka, timeline) == 0
    assert "whole timeline has been published" in capsys.readouterr().out


def test_other_timeline_is_refused(
    kafka: str, timeline: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    assert run(kafka, timeline, "--rate", "1000000", "--limit", "10") == 0
    manifest = timeline.with_suffix(".json")
    manifest.write_text(manifest.read_text().replace('"seed": 1', '"seed": 2'))

    assert run(kafka, timeline) == 1
    assert "different timeline" in capsys.readouterr().out


def test_position_can_be_read_during_a_replay(kafka: str, timeline: Path) -> None:
    command = [sys.executable, "-m", "services.replay", "--bootstrap-servers", kafka]
    command += ["--timeline", str(timeline), "--rate", "200"]
    process = subprocess.Popen(command, stdout=subprocess.DEVNULL)
    try:
        positions: list[int] = []
        deadline = time.monotonic() + 20
        while len(set(positions)) < 4:
            assert time.monotonic() < deadline
            checkpoint = read_checkpoint(kafka)
            positions.append(checkpoint.next_sequence if checkpoint else 0)
        assert process.poll() is None
    finally:
        process.kill()
        process.wait()
    assert positions == sorted(positions)


def test_second_replay_replaces_the_first(kafka: str, timeline: Path) -> None:
    command = [sys.executable, "-m", "services.replay", "--bootstrap-servers", kafka]
    command += ["--timeline", str(timeline), "--rate", "200"]
    first = subprocess.Popen(command, stdout=subprocess.PIPE, text=True)
    assert first.stdout is not None
    assert "starting at event 0" in first.stdout.readline()

    assert run(kafka, timeline, "--rate", "1000000") == 0

    output, _ = first.communicate(timeout=60)
    assert first.returncode == 1
    assert "error:" in output
    assert_matches_timeline(kafka, timeline)
