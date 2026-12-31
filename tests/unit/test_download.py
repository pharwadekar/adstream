import gzip
import hashlib
from collections.abc import Iterator
from dataclasses import replace
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from threading import Thread

import pytest

from dataset import download as dl

CONTENT = gzip.compress(("\t".join(dl.COLUMNS) + "\n" + "0\t" * 21 + "0\n").encode())


class FileServer(ThreadingHTTPServer):
    """Serves one file and records the Range header of each request."""

    def __init__(self) -> None:
        super().__init__(("127.0.0.1", 0), Handler)
        self.content = CONTENT
        self.supports_range = True
        self.ranges: list[str | None] = []

    def source(self) -> dl.Source:
        return dl.Source(
            url=f"http://127.0.0.1:{self.server_port}/file",
            size=len(self.content),
            sha256=hashlib.sha256(self.content).hexdigest(),
        )


class Handler(BaseHTTPRequestHandler):
    server: FileServer

    def do_GET(self) -> None:
        header = self.headers.get("Range")
        self.server.ranges.append(header)
        body = self.server.content
        if header and self.server.supports_range:
            body = body[int(header.removeprefix("bytes=").rstrip("-")) :]
            self.send_response(206)
        else:
            self.send_response(200)
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def log_message(self, format: str, *args: object) -> None:
        pass


@pytest.fixture
def server() -> Iterator[FileServer]:
    with FileServer() as file_server:
        thread = Thread(target=file_server.serve_forever)
        thread.start()
        yield file_server
        file_server.shutdown()
        thread.join()


@pytest.fixture
def target(tmp_path: Path) -> Path:
    return tmp_path / "raw" / "file.tsv.gz"


def write_partial(target: Path, content: bytes) -> Path:
    target.parent.mkdir(parents=True)
    partial = target.with_name(target.name + ".part")
    partial.write_bytes(content)
    return partial


def test_downloads_once(server: FileServer, target: Path) -> None:
    assert dl.download(server.source(), target) is True
    assert dl.download(server.source(), target) is False

    assert target.read_bytes() == CONTENT
    assert server.ranges == [None]


@pytest.mark.parametrize("supports_range", [True, False])
def test_resumes_partial_download(server: FileServer, target: Path, supports_range: bool) -> None:
    server.supports_range = supports_range
    partial = write_partial(target, CONTENT[:20])

    dl.download(server.source(), target)

    assert server.ranges == ["bytes=20-"]
    assert target.read_bytes() == CONTENT
    assert not partial.exists()


def test_complete_partial_needs_no_request(server: FileServer, target: Path) -> None:
    write_partial(target, CONTENT)

    dl.download(server.source(), target)

    assert server.ranges == []
    assert target.read_bytes() == CONTENT


def test_oversized_partial_is_replaced(server: FileServer, target: Path) -> None:
    write_partial(target, CONTENT + b"extra")

    dl.download(server.source(), target)

    assert target.read_bytes() == CONTENT


def test_short_download_keeps_partial(server: FileServer, target: Path) -> None:
    source = replace(server.source(), size=len(CONTENT) + 1)

    with pytest.raises(dl.DatasetError, match="interrupted"):
        dl.download(source, target)

    assert target.with_name(target.name + ".part").exists()
    assert not target.exists()


def test_wrong_checksum_is_discarded(server: FileServer, target: Path) -> None:
    source = replace(server.source(), sha256="0" * 64)

    with pytest.raises(dl.DatasetError, match="SHA-256"):
        dl.download(source, target)

    assert list(target.parent.iterdir()) == []


def test_unexpected_columns_are_rejected(server: FileServer, target: Path) -> None:
    server.content = gzip.compress(b"timestamp\tuid\n0\t1\n")

    with pytest.raises(dl.DatasetError, match="unexpected columns"):
        dl.download(server.source(), target)


def test_corrupt_existing_file_is_reported(server: FileServer, target: Path) -> None:
    target.parent.mkdir(parents=True)
    target.write_bytes(CONTENT[:-1] + b"?")

    with pytest.raises(dl.DatasetError, match="SHA-256"):
        dl.download(server.source(), target)


def test_command_line(
    server: FileServer,
    target: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    monkeypatch.setattr(dl, "CRITEO", server.source())
    assert dl.main(["--output", str(target)]) == 0
    assert "downloaded and verified" in capsys.readouterr().out

    monkeypatch.setattr(dl, "CRITEO", replace(server.source(), sha256="0" * 64))
    assert dl.main(["--output", str(target)]) == 1
    assert "error:" in capsys.readouterr().out
