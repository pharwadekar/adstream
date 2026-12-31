"""Read a timeline file from any position."""

import hashlib
import json
from collections.abc import Iterator
from pathlib import Path
from typing import Any

import duckdb

FETCH_ROWS = 1000

Row = dict[str, Any]


class SourceError(Exception):
    """The timeline file is missing or incomplete."""


class Timeline:
    def __init__(self, path: Path) -> None:
        manifest = path.with_suffix(".json")
        if not path.exists() or not manifest.exists():
            raise SourceError(f"{path} not found, run: uv run python -m dataset.timeline")
        self.path = path
        # The manifest records everything that determines the content.
        content = manifest.read_bytes()
        self.id = hashlib.sha256(content).hexdigest()[:16]
        self.total = sum(json.loads(content)["events"].values())

    def rows(self, start: int) -> Iterator[Row]:
        """Yield rows in order, beginning with sequence number ``start``."""
        with duckdb.connect() as connection:
            result = connection.execute(
                "SELECT * FROM read_parquet(?) WHERE sequence >= ?", [str(self.path), start]
            )
            names = [column[0] for column in result.description or []]
            expected = start
            while batch := result.fetchmany(FETCH_ROWS):
                for values in batch:
                    row = dict(zip(names, values, strict=True))
                    if row["sequence"] != expected:
                        raise SourceError(f"expected event {expected}, got {row['sequence']}")
                    expected += 1
                    yield row
