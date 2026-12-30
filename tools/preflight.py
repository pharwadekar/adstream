"""Check that this machine has enough disk space and a working Docker engine.

Run with ``uv run python -m tools.preflight``.
"""

import argparse
import shutil
import subprocess
from collections.abc import Sequence
from dataclasses import dataclass
from pathlib import Path

GIB = 1024**3
DOCKER_TIMEOUT_S = 20


@dataclass(frozen=True)
class CheckResult:
    name: str
    ok: bool
    detail: str


def check_disk(path: Path, min_free_gib: float) -> CheckResult:
    free_gib = shutil.disk_usage(path).free / GIB
    return CheckResult(
        name="disk",
        ok=free_gib >= min_free_gib,
        detail=f"{free_gib:.1f} GiB free, {min_free_gib:.1f} GiB required",
    )


def check_docker(min_memory_gib: float) -> CheckResult:
    """Check that the Docker engine responds and has enough memory."""
    command = ["docker", "info", "--format", "{{.MemTotal}}"]
    try:
        completed = subprocess.run(
            command, capture_output=True, text=True, timeout=DOCKER_TIMEOUT_S, check=False
        )
    except FileNotFoundError:
        return CheckResult("docker", False, "docker command not found")
    except subprocess.TimeoutExpired:
        return CheckResult("docker", False, f"no response within {DOCKER_TIMEOUT_S} s")

    # With the engine stopped, some versions still print "0" for the memory.
    output = completed.stdout.strip()
    if completed.returncode != 0 or not output.isdigit() or int(output) == 0:
        return CheckResult("docker", False, "engine is not reachable, is Docker running?")

    memory_gib = int(output) / GIB
    return CheckResult(
        name="docker",
        ok=memory_gib >= min_memory_gib,
        detail=f"{memory_gib:.1f} GiB memory, {min_memory_gib:.1f} GiB required",
    )


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Check local prerequisites for AdStream.")
    parser.add_argument("--path", type=Path, default=Path.cwd(), help="path on the disk to check")
    parser.add_argument("--min-free-gib", type=float, default=5.0)
    parser.add_argument("--min-docker-memory-gib", type=float, default=4.0)
    args = parser.parse_args(argv)

    results = [
        check_disk(args.path, args.min_free_gib),
        check_docker(args.min_docker_memory_gib),
    ]
    for result in results:
        print(f"[{'ok' if result.ok else 'FAIL'}] {result.name}: {result.detail}")
    return 0 if all(result.ok for result in results) else 1


if __name__ == "__main__":
    raise SystemExit(main())
