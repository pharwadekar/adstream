"""Convert the raw TSV into a Parquet file with a stable ID for each impression.

Later steps read the Parquet file because scanning it is much faster than
decompressing the TSV again.
"""

from pathlib import Path

import duckdb

from dataset.download import COLUMNS

DEFAULT_PATH = Path("data/interim/impressions.parquet")
MEMORY_LIMIT = "8GB"

_DOUBLE_COLUMNS = {"cost", "cpo"}


def quote(path: Path) -> str:
    """Return ``path`` as a SQL string literal."""
    return "'" + path.as_posix().replace("'", "''") + "'"


def connect(temp_dir: Path) -> duckdb.DuckDBPyConnection:
    """Open an in-memory database that spills large sorts to ``temp_dir``."""
    temp_dir.mkdir(parents=True, exist_ok=True)
    connection = duckdb.connect()
    connection.execute(f"SET memory_limit = '{MEMORY_LIMIT}'")
    connection.execute(f"SET temp_directory = {quote(temp_dir / 'duckdb-tmp')}")
    return connection


def convert(raw: Path, output: Path) -> None:
    """Write ``raw`` to ``output``, numbering rows from 0 in file order."""
    types = ", ".join(
        f"'{name}': '{'DOUBLE' if name in _DOUBLE_COLUMNS else 'BIGINT'}'" for name in COLUMNS
    )
    partial = output.with_name(output.name + ".tmp")
    with connect(output.parent) as connection:
        connection.execute(
            f"""
            COPY (
                SELECT row_number() OVER () - 1 AS impression_id, *
                FROM read_csv({quote(raw)}, delim = '\t', header = true, columns = {{{types}}})
            ) TO {quote(partial)} (FORMAT parquet, COMPRESSION zstd)
            """
        )
    partial.replace(output)


def ensure(raw: Path, output: Path) -> Path:
    """Convert ``raw`` unless an up-to-date Parquet file already exists."""
    if not output.exists() or output.stat().st_mtime < raw.stat().st_mtime:
        convert(raw, output)
    return output
