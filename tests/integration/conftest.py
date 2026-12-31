"""Run a separate Kafka for the tests, so that development data is never touched."""

import os
import subprocess
from collections.abc import Callable, Iterator
from pathlib import Path

import pytest
from confluent_kafka.admin import AdminClient

from tools import topics

ROOT = Path(__file__).parents[2]
PROJECT = "adstream-test"
PORT = "19092"

Compose = Callable[..., None]


def pytest_collection_modifyitems(items: list[pytest.Item]) -> None:
    for item in items:
        if Path(__file__).parent in item.path.parents:
            item.add_marker(pytest.mark.integration)


@pytest.fixture(scope="session")
def compose() -> Compose:
    """Run a Docker Compose command against the test project."""

    def run(*args: str) -> None:
        subprocess.run(
            ["docker", "compose", "--project-name", PROJECT, *args],
            cwd=ROOT,
            env=os.environ | {"ADSTREAM_KAFKA_PORT": PORT},
            check=True,
        )

    return run


@pytest.fixture(scope="session")
def broker(compose: Compose) -> Iterator[str]:
    compose("down", "--volumes")
    try:
        compose("up", "--detach", "--wait", "kafka")
        yield f"localhost:{PORT}"
    finally:
        compose("down", "--volumes")


@pytest.fixture
def kafka(broker: str) -> str:
    """Return the address of a Kafka broker with empty topics."""
    topics.reset(AdminClient({"bootstrap.servers": broker}))
    return broker
