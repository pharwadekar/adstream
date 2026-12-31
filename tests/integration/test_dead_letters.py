import json
from pathlib import Path

import duckdb
import pytest
from confluent_kafka import Producer

from services import dead_letters
from tests.integration.test_replay import consume, run, timeline  # noqa: F401
from tests.unit.conftest import write_raw  # noqa: F401
from tests.unit.test_contracts import EVENTS


def test_malformed_events_do_not_stop_the_replay(
    kafka: str,
    timeline: Path,  # noqa: F811
    tmp_path: Path,
) -> None:
    broken = tmp_path / "broken.parquet"
    duckdb.execute(
        f"""
        COPY (
            SELECT * REPLACE (CASE WHEN sequence IN (10, 2000) THEN -1 ELSE user_id END AS user_id)
            FROM read_parquet('{timeline.as_posix()}') ORDER BY sequence
        ) TO '{broken.as_posix()}' (FORMAT parquet)
        """
    )
    broken.with_suffix(".json").write_text(timeline.with_suffix(".json").read_text())

    assert run(kafka, broken, "--rate", "1000000") == 0

    letters = [value for _, value in consume(kafka, "dead-letter-queue")]
    assert len(letters) == 2
    assert all("user_id" in value["reason"] for value in letters)
    delivered = sum(len(consume(kafka, t)) for t in ("ad-impressions", "ad-clicks"))
    assert delivered == 6000 - 2


def test_reprocessing(kafka: str, capsys: pytest.CaptureFixture[str]) -> None:
    producer = Producer({"bootstrap.servers": kafka})
    for event in (EVENTS["click"], EVENTS["click"] | {"user_id": -1}, EVENTS["impression"]):
        message = dead_letters.letter("test", "reason", json.dumps(event))
        producer.produce(message.topic, message.value)
    assert producer.flush(10) == 0

    assert dead_letters.main(["--bootstrap-servers", kafka]) == 0
    assert "republished 2, still invalid 1" in capsys.readouterr().out
    assert [event for _, event in consume(kafka, "ad-clicks")] == [EVENTS["click"]]
    assert [event for _, event in consume(kafka, "ad-impressions")] == [EVENTS["impression"]]

    # Only the invalid event is left, and nothing is published twice.
    assert dead_letters.main(["--bootstrap-servers", kafka]) == 0
    assert "republished 0, still invalid 1" in capsys.readouterr().out
    assert len(consume(kafka, "ad-clicks")) == 1
    assert consume(kafka, "dead-letter-queue")[-1][1]["attempts"] == 3
