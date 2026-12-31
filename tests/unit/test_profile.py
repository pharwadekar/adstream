from pathlib import Path

import duckdb
import pytest

from dataset import impressions, profile
from tests.unit.conftest import RawRow, WriteRaw


def test_impression_ids_follow_file_order(
    write_raw: WriteRaw, raw_rows: list[RawRow], tmp_path: Path
) -> None:
    output = impressions.ensure(write_raw(raw_rows), tmp_path / "it's" / "impressions.parquet")

    rows = duckdb.execute(
        'SELECT impression_id, "timestamp", uid, cost FROM read_parquet(?)', [str(output)]
    ).fetchall()

    expected = [
        (i, row["timestamp"], row["uid"], row.get("cost", 0.0001)) for i, row in enumerate(raw_rows)
    ]
    assert rows == expected


def test_profile_counts(write_raw: WriteRaw, raw_rows: list[RawRow], tmp_path: Path) -> None:
    result = profile.measure(impressions.ensure(write_raw(raw_rows), tmp_path / "i.parquet"))

    overview = dict(result.overview)
    assert overview["Impressions"] == "6"
    assert overview["Users"] == "4"
    assert overview["Clicked impressions"] == "4 (66.7%)"
    assert overview["Distinct `conversion_id` values"] == "1"
    assert overview["Distinct conversions (`conversion_id` and `uid`)"] == "2"
    assert overview["`conversion_id` values shared by several users"] == "1"
    assert set(result.violations) == set(profile.ASSUMPTIONS)
    assert not any(result.violations.values())


BROKEN_ROWS: list[tuple[str, dict[str, int | float]]] = [
    ("Rows are sorted by timestamp", {"timestamp": 1}),
    ("Conversion fields are set exactly when `conversion = 1`", {"conversion_id": 9}),
    (
        "Every converted impression was clicked",
        {"conversion": 1, "conversion_id": 9, "conversion_timestamp": 900},
    ),
    (
        "Conversions happen after their impression",
        {"click": 1, "conversion": 1, "conversion_id": 9, "conversion_timestamp": 500},
    ),
    (
        "`conversion_id` and `uid` together identify one conversion",
        {"uid": 1, "click": 1, "conversion": 1, "conversion_id": 7, "conversion_timestamp": 900},
    ),
]


@pytest.mark.parametrize(("assumption", "change"), BROKEN_ROWS)
def test_broken_assumption_fails_the_run(
    write_raw: WriteRaw,
    raw_rows: list[RawRow],
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
    assumption: str,
    change: RawRow,
) -> None:
    row: RawRow = {"timestamp": 500, "uid": 5, "campaign": 10}
    raw = write_raw([*raw_rows, row | change])
    report = tmp_path / "report.md"

    exit_code = profile.main(
        ["--raw", str(raw), "--impressions", str(tmp_path / "i.parquet"), "--report", str(report)]
    )

    assert exit_code == 1
    assert f"assumption does not hold: {assumption}" in capsys.readouterr().out
    assert "**1 violations**" in report.read_text(encoding="utf-8")


def test_missing_raw_file(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    assert profile.main(["--raw", str(tmp_path / "missing.gz")]) == 1
    assert "dataset.download" in capsys.readouterr().out


@pytest.mark.parametrize(
    ("seconds", "expected"),
    [(17, "17 seconds"), (90, "1.5 minutes"), (7200, "2.0 hours"), (129600, "1.5 days")],
)
def test_duration(seconds: float, expected: str) -> None:
    assert profile._duration(seconds) == expected
