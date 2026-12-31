"""Download the Criteo attribution dataset and verify it.

Run with ``uv run python -m dataset.download``. Interrupted downloads resume.
"""

import argparse
import gzip
import hashlib
import urllib.request
from collections.abc import Sequence
from dataclasses import dataclass
from pathlib import Path

CHUNK_BYTES = 1024 * 1024
TIMEOUT_S = 60
DEFAULT_PATH = Path("data/raw/criteo_attribution_dataset.tsv.gz")

COLUMNS = (
    "timestamp",
    "uid",
    "campaign",
    "conversion",
    "conversion_timestamp",
    "conversion_id",
    "attribution",
    "click",
    "click_pos",
    "click_nb",
    "cost",
    "cpo",
    "time_since_last_click",
    *(f"cat{i}" for i in range(1, 10)),
)


class DatasetError(Exception):
    """The dataset file is missing, incomplete or not what we expect."""


@dataclass(frozen=True)
class Source:
    url: str
    size: int
    sha256: str


# Pinned to a commit so the file cannot change underneath us.
CRITEO = Source(
    url=(
        "https://huggingface.co/datasets/criteo/criteo-attribution-dataset/resolve/"
        "904188a63cbad78bee43cd26ff5ee4ac77903986/criteo_attribution_dataset.tsv.gz"
    ),
    size=653_015_824,
    sha256="94ac7a465564349bc7ba008602211d5990a3c53cc133abc0aadef61ea2391a98",
)


def verify_checksum(path: Path, source: Source) -> None:
    size = path.stat().st_size
    if size != source.size:
        raise DatasetError(f"{path.name}: expected {source.size} bytes, got {size}")
    with path.open("rb") as file:
        actual = hashlib.file_digest(file, "sha256").hexdigest()
    if actual != source.sha256:
        raise DatasetError(f"{path.name}: expected SHA-256 {source.sha256}, got {actual}")


def verify_columns(path: Path) -> None:
    with gzip.open(path, "rt", encoding="utf-8") as file:
        header = tuple(file.readline().rstrip("\r\n").split("\t"))
    if header != COLUMNS:
        raise DatasetError(f"{path.name}: unexpected columns {header}")


def fetch(source: Source, partial: Path) -> None:
    """Download into ``partial``, continuing from any bytes already there."""
    offset = partial.stat().st_size if partial.exists() else 0
    if offset == source.size:
        return
    if offset > source.size:
        offset = 0

    request = urllib.request.Request(source.url)
    if offset:
        request.add_header("Range", f"bytes={offset}-")
    with urllib.request.urlopen(request, timeout=TIMEOUT_S) as response:
        # A server that ignores Range replies 200 with the whole file.
        resumed = offset > 0 and response.status == 206
        with partial.open("ab" if resumed else "wb") as file:
            while chunk := response.read(CHUNK_BYTES):
                file.write(chunk)


def download(source: Source, target: Path) -> bool:
    """Make sure a verified copy exists at ``target``.

    Returns True if the file was downloaded and False if it was already there.
    """
    if target.exists():
        verify_checksum(target, source)
        verify_columns(target)
        return False

    target.parent.mkdir(parents=True, exist_ok=True)
    partial = target.with_name(target.name + ".part")
    fetch(source, partial)
    if partial.stat().st_size < source.size:
        raise DatasetError("download was interrupted, run the command again to resume")
    try:
        verify_checksum(partial, source)
        verify_columns(partial)
    except DatasetError:
        partial.unlink()
        raise
    partial.replace(target)
    return True


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Download and verify the Criteo dataset.")
    parser.add_argument("--output", type=Path, default=DEFAULT_PATH)
    args = parser.parse_args(argv)

    try:
        downloaded = download(CRITEO, args.output)
    except (DatasetError, OSError) as error:
        print(f"error: {error}")
        return 1
    print(f"{'downloaded' if downloaded else 'already present'} and verified: {args.output}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
