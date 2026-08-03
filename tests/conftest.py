"""Shared fixtures. Integration tests need the docker-compose stack up
(`make up` + `make migrate`); they are skipped automatically when Redpanda or
Postgres are unreachable, so `pytest` stays green on a machine without them.
"""

from __future__ import annotations

import socket
from urllib.parse import urlparse

import pytest

from tidal.config import get_settings


def _reachable(host: str, port: int, timeout: float = 1.0) -> bool:
    try:
        with socket.create_connection((host, port), timeout=timeout):
            return True
    except OSError:
        return False


@pytest.fixture(scope="session")
def settings():
    return get_settings()


@pytest.fixture(scope="session")
def require_kafka(settings):
    host, _, port = settings.kafka_bootstrap.partition(":")
    if not _reachable(host, int(port or 9092)):
        pytest.skip("Redpanda not reachable — run `make up`")


@pytest.fixture(scope="session")
def require_db(settings):
    parsed = urlparse(settings.database_url)
    if not _reachable(parsed.hostname or "localhost", parsed.port or 5432):
        pytest.skip("Postgres not reachable — run `make up`")
