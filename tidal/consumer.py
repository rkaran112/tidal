"""The sink consumer loop.

Manual partition assignment with ``enable.auto.commit=false``: at startup we read
the offsets from ``consumer_offsets`` (the sink, never Kafka) and ``seek`` there,
then hand each poll batch to :func:`tidal.sink.apply_batch`, which advances data
and offset atomically. Kafka's own committed offsets are ignored entirely.
"""

from __future__ import annotations

import argparse
import time
from collections.abc import Callable

from confluent_kafka import OFFSET_BEGINNING, Consumer, KafkaError, TopicPartition

from tidal import metrics
from tidal.config import Settings, get_settings
from tidal.db import connect
from tidal.kafka import ensure_topic, make_consumer
from tidal.models import SinkEvent, parse_message
from tidal.sink import BatchResult, apply_batch, read_offsets

BatchCallback = Callable[[BatchResult, list[SinkEvent]], None]


def _assign_from_sink(consumer: Consumer, settings: Settings, group: str) -> dict[int, int]:
    """Seek every partition to the offset stored in the sink (+1 = next to read).

    Returns the next-offset map so the loop can detect when it has caught up to
    the log end without trusting Kafka's client-side position bookkeeping.
    """
    with connect(autocommit=True) as conn:
        stored = read_offsets(conn, group, settings.topic)
    parts: list[TopicPartition] = []
    next_offset: dict[int, int] = {}
    for p in range(settings.partitions):
        last = stored.get(p)
        start = (last + 1) if last is not None else OFFSET_BEGINNING
        parts.append(TopicPartition(settings.topic, p, start))
        next_offset[p] = (last + 1) if last is not None else 0
    consumer.assign(parts)
    return next_offset


def _caught_up(consumer: Consumer, settings: Settings, next_offset: dict[int, int]) -> bool:
    for p in range(settings.partitions):
        _, high = consumer.get_watermark_offsets(
            TopicPartition(settings.topic, p), timeout=5, cached=False
        )
        if next_offset.get(p, 0) < high:
            return False
    return True


def run(
    settings: Settings | None = None,
    *,
    group: str | None = None,
    max_messages: int | None = None,
    drain: bool = False,
    broken: bool = False,
    idle_polls: int = 5,
    on_batch: BatchCallback | None = None,
    metrics_port: int | None = None,
) -> int:
    """Consume and sink until ``max_messages`` reached, drained, or interrupted."""
    settings = settings or get_settings()
    group = group or settings.consumer_group
    ensure_topic(settings)
    if metrics_port is not None:
        metrics.start_server(metrics_port)

    consumer = make_consumer(settings, group=group)
    next_offset = _assign_from_sink(consumer, settings, group)

    conn = connect(autocommit=True)
    processed = 0
    empty_streak = 0
    batch_no = 0
    try:
        while True:
            if max_messages is not None and processed >= max_messages:
                break
            msgs = consumer.consume(
                num_messages=settings.batch_size, timeout=settings.poll_timeout_s
            )
            batch: list[SinkEvent] = []
            for m in msgs:
                err = m.error()
                if err is not None:
                    if err.code() == KafkaError._PARTITION_EOF:
                        continue
                    raise RuntimeError(f"consumer error: {err}")
                batch.append(parse_message(settings.topic, m))

            if not batch:
                empty_streak += 1
                if drain and (
                    _caught_up(consumer, settings, next_offset) or empty_streak >= idle_polls
                ):
                    break
                continue

            empty_streak = 0
            t0 = time.perf_counter()
            result = apply_batch(conn, batch, group=group, settings=settings, broken=broken)
            for e in batch:
                next_offset[e.partition] = max(next_offset.get(e.partition, 0), e.offset + 1)
            processed += len(batch)
            batch_no += 1
            if metrics_port is not None:
                metrics.record_batch(result, time.perf_counter() - t0)
                if batch_no % 10 == 0:
                    metrics.refresh_gauges(
                        conn, settings.topic, _lag(consumer, settings, next_offset)
                    )
            if on_batch is not None:
                on_batch(result, batch)
    finally:
        conn.close()
        consumer.close()
    return processed


def _lag(consumer: Consumer, settings: Settings, next_offset: dict[int, int]) -> dict[int, int]:
    """Per-partition events still behind the log end."""
    out: dict[int, int] = {}
    for p in range(settings.partitions):
        _, high = consumer.get_watermark_offsets(
            TopicPartition(settings.topic, p), timeout=5, cached=True
        )
        out[p] = high - next_offset.get(p, 0)
    return out


def main(argv: list[str] | None = None) -> None:
    p = argparse.ArgumentParser(description="tidal sink consumer")
    p.add_argument("--group", default=None)
    p.add_argument("--max-messages", type=int, default=None)
    p.add_argument("--drain", action="store_true", help="exit once caught up to the log end")
    p.add_argument(
        "--broken", action="store_true", help="negative control: offsets outside the txn"
    )
    p.add_argument("--metrics-port", type=int, default=None, help="expose Prometheus metrics here")
    a = p.parse_args(argv)
    total = run(
        group=a.group,
        max_messages=a.max_messages,
        drain=a.drain,
        broken=a.broken,
        metrics_port=a.metrics_port,
    )
    print(f"consumer: processed {total} messages")


if __name__ == "__main__":
    main()
