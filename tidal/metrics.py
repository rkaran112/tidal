"""Prometheus instrumentation for the sink.

Exposes the numbers an on-call engineer actually reaches for during a streaming
incident: per-partition consumer lag, **watermark skew** (how far the fastest
partition is ahead of the slowest — the thing that stalls window closing), the
amendment and quarantine rates (are we silently rewriting history?), and a batch
duration histogram. Counters advance in the hot path; gauges are refreshed from
the sink and the broker on a cadence.
"""

from __future__ import annotations

import psycopg
from prometheus_client import Counter, Gauge, Histogram, start_http_server

from tidal.sink import BatchResult

BATCHES = Counter("tidal_batches_total", "Batches committed")
EVENTS_INSERTED = Counter("tidal_events_inserted_total", "New raw events inserted")
AMENDMENTS = Counter("tidal_amendments_total", "Late-arrival amendments applied")
QUARANTINED = Counter("tidal_quarantined_total", "Events quarantined (beyond amendment window)")
BATCH_DURATION = Histogram(
    "tidal_batch_duration_seconds",
    "Wall time to process and commit one batch",
    buckets=(0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5),
)

CONSUMER_LAG = Gauge(
    "tidal_consumer_lag_events", "Uncommitted events behind the log end", ["partition"]
)
WATERMARK_SKEW = Gauge(
    "tidal_watermark_skew_seconds", "max − min partition watermark over non-idle partitions"
)
PARTITION_WATERMARK = Gauge(
    "tidal_partition_watermark_timestamp_seconds",
    "Per-partition watermark (unix seconds)",
    ["partition"],
)
QUARANTINE_ROWS = Gauge("tidal_quarantine_rows", "Total rows currently in quarantine")

_server_started = False


def start_server(port: int) -> None:
    global _server_started
    if not _server_started:
        start_http_server(port)
        _server_started = True


def record_batch(result: BatchResult, duration_s: float) -> None:
    BATCHES.inc()
    EVENTS_INSERTED.inc(result.inserted)
    AMENDMENTS.inc(result.amended)
    QUARANTINED.inc(result.quarantined)
    BATCH_DURATION.observe(duration_s)


def refresh_gauges(conn: psycopg.Connection, topic: str, lag: dict[int, int]) -> None:
    """Set the DB/broker-derived gauges. ``lag`` is per-partition events behind."""
    for partition, behind in lag.items():
        CONSUMER_LAG.labels(partition=str(partition)).set(max(behind, 0))

    rows = conn.execute(
        "SELECT partition, extract(epoch FROM watermark), idle FROM watermarks WHERE topic = %s",
        (topic,),
    ).fetchall()
    active = [(int(p), float(w)) for p, w, idle in rows if not idle]
    for p, w in active:
        PARTITION_WATERMARK.labels(partition=str(p)).set(w)
    if active:
        wms = [w for _, w in active]
        WATERMARK_SKEW.set(max(wms) - min(wms))

    q = conn.execute("SELECT count(*) FROM quarantine").fetchone()
    QUARANTINE_ROWS.set(q[0] if q else 0)
