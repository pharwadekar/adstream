import hashlib
import json
import math
from pathlib import Path
from typing import Any

import duckdb
import pytest

from contracts import events
from dataset import impressions, timeline
from tests.unit.conftest import RawRow, WriteRaw

Row = dict[str, Any]


def read(path: Path) -> list[Row]:
    result = duckdb.execute("SELECT * FROM read_parquet(?)", [str(path)])
    names = [column[0] for column in result.description or []]
    return [dict(zip(names, row, strict=True)) for row in result.fetchall()]


def build(raw: Path, output: Path, settings: timeline.Settings | None = None) -> list[Row]:
    source = impressions.ensure(raw, raw.with_name("impressions.parquet"))
    timeline.build(source, output, settings or timeline.Settings())
    return read(output)


@pytest.fixture
def rows(write_raw: WriteRaw, raw_rows: list[RawRow], tmp_path: Path) -> list[Row]:
    return build(write_raw(raw_rows), tmp_path / "timeline.parquet")


def of_type(rows: list[Row], event_type: str) -> list[Row]:
    return [row for row in rows if row["event_type"] == event_type]


def test_every_event_matches_its_schema(rows: list[Row]) -> None:
    for row in rows:
        events.validate(timeline.to_event(row, produced_at=1))


def test_events_are_numbered_in_time_order(rows: list[Row]) -> None:
    assert [row["sequence"] for row in rows] == list(range(len(rows)))
    times = [row["event_time"] for row in rows]
    assert times == sorted(times)


def test_impressions_carry_no_outcomes(rows: list[Row]) -> None:
    impression_events = [timeline.to_event(row, 1) for row in of_type(rows, "impression")]

    assert len(impression_events) == 6
    for event in impression_events:
        assert not set(events.OUTCOME_FIELDS) & (set(event) | set(event["context"]))


def test_conversions_are_published_once_per_user(rows: list[Row]) -> None:
    conversions = of_type(rows, "conversion")

    # Users 1 and 3 share conversion_id 7. User 1 has two clicks before it.
    assert [(c["event_id"], c["impression_ids"], c["event_time"]) for c in conversions] == [
        ("v-7-3", [3], 201),
        ("v-7-1", [0, 2], 5000),
    ]
    assert [c["attributed"] for c in conversions] == [False, True]


def test_click_delay_is_repeatable(rows: list[Row]) -> None:
    """Recompute the delays in Python, so a DuckDB change cannot alter them unnoticed."""
    settings = timeline.Settings()
    shown_at = {row["impression_id"]: row["event_time"] for row in of_type(rows, "impression")}
    clicks = {row["impression_id"]: row["event_time"] for row in of_type(rows, "click")}

    assert set(clicks) == {0, 2, 3, 4}
    for impression_id in (0, 2, 4):
        digest = hashlib.md5(f"click:{settings.seed}:{impression_id}".encode()).digest()
        uniform = (float(int.from_bytes(digest[8:], "little")) + 1) / 2**64
        delay = max(1, round(-settings.click_delay_mean_s * math.log(uniform)))
        assert clicks[impression_id] - shown_at[impression_id] == delay


def test_click_stays_before_a_fast_conversion(rows: list[Row]) -> None:
    # Impression 3 is shown at 200 and converts at 201.
    click = next(row for row in of_type(rows, "click") if row["impression_id"] == 3)

    assert click["event_time"] == 200


def test_seed_changes_only_click_times(
    write_raw: WriteRaw, raw_rows: list[RawRow], tmp_path: Path
) -> None:
    raw = write_raw(raw_rows)
    first = build(raw, tmp_path / "a.parquet", timeline.Settings(seed=1))
    again = build(raw, tmp_path / "b.parquet", timeline.Settings(seed=1))
    other = build(raw, tmp_path / "c.parquet", timeline.Settings(seed=2))

    def click_times(rows: list[Row]) -> dict[int, int]:
        return {row["impression_id"]: row["event_time"] for row in of_type(rows, "click")}

    assert first == again
    assert click_times(first) != click_times(other)
    assert [row["event_id"] for row in of_type(first, "impression")] == [
        row["event_id"] for row in of_type(other, "impression")
    ]


def test_sample_keeps_whole_users(write_raw: WriteRaw, tmp_path: Path) -> None:
    raw = write_raw(
        [{"timestamp": i, "uid": i % 200, "campaign": 1, "click": 1} for i in range(1000)]
    )

    rows = build(raw, tmp_path / "s.parquet", timeline.Settings(sample_percent=25))

    per_user: dict[int, int] = {}
    for row in of_type(rows, "impression"):
        per_user[row["user_id"]] = per_user.get(row["user_id"], 0) + 1
    assert set(per_user.values()) == {5}
    assert 25 <= len(per_user) <= 75


def test_mismatched_counts_are_rejected(
    write_raw: WriteRaw,
    raw_rows: list[RawRow],
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    create_views = timeline._create_views

    def drop_a_click(connection: duckdb.DuckDBPyConnection, *args: Any) -> None:
        create_views(connection, *args)
        connection.execute("DELETE FROM clicks WHERE impression_id = 4")

    monkeypatch.setattr(timeline, "_create_views", drop_a_click)

    with pytest.raises(timeline.TimelineError, match="click: expected 4 events, got 3"):
        build(write_raw(raw_rows), tmp_path / "out" / "timeline.parquet")
    assert not list((tmp_path / "out").glob("timeline*"))


def test_command_line(
    write_raw: WriteRaw,
    raw_rows: list[RawRow],
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
) -> None:
    raw = write_raw(raw_rows)
    arguments = ["--raw", str(raw), "--impressions", str(tmp_path / "i.parquet")]

    assert timeline.main([*arguments, "--output-dir", str(tmp_path / "out")]) == 0

    assert "conversion: 2" in capsys.readouterr().out
    manifest = json.loads((tmp_path / "out" / "full.json").read_text(encoding="utf-8"))
    assert manifest["events"] == {"impression": 6, "click": 4, "conversion": 2}
    assert manifest["settings"]["seed"] == 1

    assert timeline.main(["--raw", str(tmp_path / "missing.gz")]) == 1
    with pytest.raises(SystemExit):
        timeline.main([*arguments, "--sample-percent", "0"])
