"""Runtime configuration, loaded from the environment (prefix ``TIDAL_``).

Local dev defaults point at the ports docker-compose publishes on the host
(Postgres on 5433, Redpanda on 9092). Inside a container these are overridden
by the ``TIDAL_*`` env vars set in docker-compose.yml.
"""

from __future__ import annotations

from functools import lru_cache

from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    model_config = SettingsConfigDict(
        env_prefix="TIDAL_", env_file=".env", extra="ignore"
    )

    # Kafka / Redpanda
    kafka_bootstrap: str = "localhost:9092"
    topic: str = "events"
    partitions: int = 4
    consumer_group: str = "tidal-sink"

    # Postgres sink
    database_url: str = "postgresql://tidal:tidal@localhost:5433/tidal"

    # Consumer loop tuning
    batch_size: int = 500
    poll_timeout_s: float = 1.0

    # Watermark / windowing knobs (used from Phase 3 on)
    allowed_lateness_s: int = 300
    idle_timeout_s: int = 30
    amendment_window_days: int = 7


@lru_cache
def get_settings() -> Settings:
    return Settings()
