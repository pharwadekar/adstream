import gzip
from collections.abc import Callable
from pathlib import Path

import pytest

from dataset.download import COLUMNS

RawRow = dict[str, int | float]
WriteRaw = Callable[[list[RawRow]], Path]

DEFAULTS: RawRow = {
    "conversion": 0,
    "conversion_timestamp": -1,
    "conversion_id": -1,
    "attribution": 0,
    "click": 0,
    "click_pos": -1,
    "click_nb": -1,
    "cost": 0.0001,
    "cpo": 0.1,
    "time_since_last_click": -1,
    **{f"cat{i}": 100 + i for i in range(1, 10)},
}


@pytest.fixture
def write_raw(tmp_path: Path) -> WriteRaw:
    """Write synthetic rows in the format of the raw dataset."""

    def write(rows: list[RawRow]) -> Path:
        path = tmp_path / "raw.tsv.gz"
        with gzip.open(path, "wt", encoding="utf-8", newline="\n") as file:
            file.write("\t".join(COLUMNS) + "\n")
            for row in rows:
                values = DEFAULTS | row
                file.write("\t".join(str(values[name]) for name in COLUMNS) + "\n")
        return path

    return write


@pytest.fixture
def raw_rows() -> list[RawRow]:
    """Six impressions and two conversions that share a ``conversion_id``."""
    return [
        {"timestamp": 0, "uid": 1, "campaign": 10, "click": 1, "conversion": 1}
        | {"conversion_timestamp": 5000, "conversion_id": 7, "attribution": 1},
        {"timestamp": 0, "uid": 2, "campaign": 10},
        {"timestamp": 100, "uid": 1, "campaign": 10, "click": 1, "conversion": 1}
        | {"conversion_timestamp": 5000, "conversion_id": 7, "attribution": 1}
        | {"time_since_last_click": 100},
        {"timestamp": 200, "uid": 3, "campaign": 20, "click": 1, "conversion": 1}
        | {"conversion_timestamp": 201, "conversion_id": 7, "cost": 0.0003},
        {"timestamp": 300, "uid": 2, "campaign": 20, "click": 1},
        {"timestamp": 400, "uid": 4, "campaign": 20},
    ]
