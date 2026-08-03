"""Unit tests that need no infra — these keep CI meaningful even without Docker."""

from __future__ import annotations

from tidal.config import Settings


def test_defaults_are_sane() -> None:
    s = Settings()
    assert s.topic == "events"
    assert s.partitions == 4
    assert s.batch_size > 0
    assert s.consumer_group


def test_env_prefix_override(monkeypatch) -> None:
    monkeypatch.setenv("TIDAL_TOPIC", "custom-topic")
    monkeypatch.setenv("TIDAL_PARTITIONS", "8")
    s = Settings()
    assert s.topic == "custom-topic"
    assert s.partitions == 8
