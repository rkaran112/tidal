"""Test/chaos plumbing shared by the pytest suite and ``chaos/runner.py``.

Keeps the awkward bits — a throwaway topic per run, reading topic end offsets,
truncating the sink between runs — in one place so both callers exercise the
exact same setup the real pipeline uses.
"""

from __future__ import annotations

import uuid

import psycopg
from confluent_kafka import TopicPartition

from tidal.config import Settings, get_settings
from tidal.kafka import ensure_topic, make_consumer

SINK_TABLES = (
    "events_raw",
    "consumer_offsets",
    "watermarks",
    "daily_agg",
    "amendments",
    "quarantine",
)


def fresh_settings(topic: str | None = None, **overrides: object) -> Settings:
    """A Settings pointed at a unique topic, so runs never read each other's data."""
    base = get_settings().model_dump()
    base.update(overrides)
    base["topic"] = topic or f"events-{uuid.uuid4().hex[:8]}"
    return Settings(**base)


def truncate_sink(conn: psycopg.Connection) -> None:
    conn.execute(f"TRUNCATE {', '.join(SINK_TABLES)}")
    if not conn.autocommit:
        conn.commit()


def end_offsets(settings: Settings) -> dict[int, int]:
    """High-watermark (next) offset per partition — the drain target."""
    ensure_topic(settings)
    consumer = make_consumer(settings, group=f"endoffsets-{uuid.uuid4().hex[:8]}")
    try:
        out: dict[int, int] = {}
        for p in range(settings.partitions):
            _, high = consumer.get_watermark_offsets(
                TopicPartition(settings.topic, p), timeout=10, cached=False
            )
            out[p] = high
        return out
    finally:
        consumer.close()
