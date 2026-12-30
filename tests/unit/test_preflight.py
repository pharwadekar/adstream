import subprocess
from pathlib import Path
from types import SimpleNamespace

import pytest

from tools import preflight


def fake_docker(monkeypatch: pytest.MonkeyPatch, returncode: int, stdout: str) -> None:
    def run(*args: object, **kwargs: object) -> subprocess.CompletedProcess[str]:
        return subprocess.CompletedProcess([], returncode, stdout=stdout, stderr="")

    monkeypatch.setattr("subprocess.run", run)


def fake_free_space(monkeypatch: pytest.MonkeyPatch, gib: float) -> None:
    usage = SimpleNamespace(free=int(gib * preflight.GIB))
    monkeypatch.setattr("shutil.disk_usage", lambda path: usage)


@pytest.mark.parametrize(("free", "expected"), [(9.9, False), (10.0, True), (50.0, True)])
def test_disk_threshold(monkeypatch: pytest.MonkeyPatch, free: float, expected: bool) -> None:
    fake_free_space(monkeypatch, free)

    assert preflight.check_disk(Path(), min_free_gib=10.0).ok is expected


@pytest.mark.parametrize(("memory", "expected"), [(3, False), (4, True), (16, True)])
def test_docker_memory_threshold(
    monkeypatch: pytest.MonkeyPatch, memory: int, expected: bool
) -> None:
    fake_docker(monkeypatch, 0, f"{memory * preflight.GIB}\n")

    assert preflight.check_docker(min_memory_gib=4.0).ok is expected


@pytest.mark.parametrize(("returncode", "stdout"), [(1, ""), (0, "0\n"), (0, "unexpected")])
def test_docker_engine_not_reachable(
    monkeypatch: pytest.MonkeyPatch, returncode: int, stdout: str
) -> None:
    fake_docker(monkeypatch, returncode, stdout)

    result = preflight.check_docker(min_memory_gib=4.0)

    assert not result.ok
    assert "not reachable" in result.detail


@pytest.mark.parametrize(
    ("error", "message"),
    [
        (FileNotFoundError(), "not found"),
        (subprocess.TimeoutExpired("docker", preflight.DOCKER_TIMEOUT_S), "no response"),
    ],
)
def test_docker_command_fails(
    monkeypatch: pytest.MonkeyPatch, error: Exception, message: str
) -> None:
    def run(*args: object, **kwargs: object) -> None:
        raise error

    monkeypatch.setattr("subprocess.run", run)

    result = preflight.check_docker(min_memory_gib=4.0)

    assert not result.ok
    assert message in result.detail


@pytest.mark.parametrize(("free", "exit_code"), [(1.0, 1), (100.0, 0)])
def test_exit_code_reflects_results(
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
    free: float,
    exit_code: int,
) -> None:
    fake_free_space(monkeypatch, free)
    fake_docker(monkeypatch, 0, str(16 * preflight.GIB))

    assert preflight.main([]) == exit_code
    assert ("[FAIL] disk" in capsys.readouterr().out) is (exit_code == 1)
