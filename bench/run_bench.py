"""Throughput and end-to-end lag benchmark (SPEC.md Phase 7).

Producer and consumers run concurrently against a fresh topic. Each message
carries its produce wall-clock, and the sink records ``commit_time − produced_at``
per event — a real streaming lag, not a backlog-drain artifact. We sweep batch
size (100 / 500 / 2000) against consumer count (1 / 2 / 4) and print a table.

Honest caveat (also in RESULTS.md): lag is measured from *ingest/produce* time,
not the original event time. Late events are late by construction (the generator
pushes their event_time into the past), so measuring from event time would
conflate injected lateness with pipeline latency.
"""

from __future__ import annotations

import argparse
import json
import platform
import threading
import time
from dataclasses import dataclass

from confluent_kafka import OFFSET_BEGINNING, KafkaError, TopicPartition

from tidal.config import Settings
from tidal.db import connect
from tidal.generator import GeneratorConfig, LogicalEvent, generate_events
from tidal.harness import fresh_settings, truncate_sink
from tidal.kafka import ensure_topic, make_consumer, make_producer
from tidal.models import parse_message
from tidal.sink import apply_batch, read_offsets

BATCH_SIZES = (100, 500, 2000)
CONSUMER_COUNTS = (1, 2, 4)


@dataclass
class BenchRow:
    batch_size: int
    consumers: int
    events: int
    throughput: float
    p50_ms: float
    p95_ms: float
    p99_ms: float


def _produce_bench(
    events: list[LogicalEvent],
    settings: Settings,
    done: threading.Event,
    rate: float = 0.0,
) -> None:
    """Produce events, each stamped with its wall-clock. ``rate`` > 0 paces the
    producer (events/sec) so the consumer can keep up and lag reflects real
    processing latency rather than backlog age; ``rate`` = 0 floods for throughput."""
    ensure_topic(settings)
    producer = make_producer(settings)
    interval = 1.0 / rate if rate > 0 else 0.0
    start = time.perf_counter()
    for i, ev in enumerate(events):
        body = {
            "event_id": ev.event_id,
            "entity_id": ev.entity_id,
            "event_time": ev.event_time.isoformat(),
            "measure": str(ev.measure),
            "produced_at": time.time(),
        }
        producer.produce(
            topic=settings.topic, key=ev.entity_id.encode(), value=json.dumps(body).encode()
        )
        if i % 5000 == 0:
            producer.poll(0)
        if interval:
            target = start + (i + 1) * interval
            slack = target - time.perf_counter()
            if slack > 0:
                time.sleep(slack)
    producer.flush(60)
    done.set()


def _consume_subset(
    settings: Settings,
    group: str,
    partitions: list[int],
    produced_done: threading.Event,
    out_lags: list[float],
) -> None:
    consumer = make_consumer(settings, group=group)
    with connect(autocommit=True) as conn0:
        stored = read_offsets(conn0, group, settings.topic)
    assignment: list[TopicPartition] = []
    next_off: dict[int, int] = {}
    for p in partitions:
        last = stored.get(p)
        assignment.append(
            TopicPartition(settings.topic, p, (last + 1) if last is not None else OFFSET_BEGINNING)
        )
        next_off[p] = (last + 1) if last is not None else 0
    consumer.assign(assignment)

    def caught_up() -> bool:
        for p in partitions:
            _, high = consumer.get_watermark_offsets(
                TopicPartition(settings.topic, p), timeout=5, cached=False
            )
            if next_off.get(p, 0) < high:
                return False
        return True

    conn = connect(autocommit=True)
    try:
        while True:
            msgs = consumer.consume(num_messages=settings.batch_size, timeout=0.5)
            batch = []
            for m in msgs:
                err = m.error()
                if err is not None:
                    if err.code() == KafkaError._PARTITION_EOF:
                        continue
                    raise RuntimeError(err)
                batch.append(parse_message(settings.topic, m))
            if not batch:
                if produced_done.is_set() and caught_up():
                    break
                continue
            apply_batch(conn, batch, group=group, settings=settings)
            commit_t = time.time()
            for e in batch:
                if e.produced_at is not None:
                    out_lags.append((commit_t - e.produced_at) * 1000.0)
                next_off[e.partition] = max(next_off.get(e.partition, 0), e.offset + 1)
    finally:
        conn.close()
        consumer.close()


def _split_partitions(total: int, n: int) -> list[list[int]]:
    return [list(range(i, total, n)) for i in range(n)]


def _one_pass(
    events: list[LogicalEvent], batch_size: int, consumers: int, rate: float
) -> tuple[float, list[float]]:
    """Run producer + N consumers once against a fresh topic; return
    (throughput, sorted lags in ms). A new topic per pass avoids re-reading a
    previous pass's messages after the sink offsets are truncated."""
    settings = fresh_settings(batch_size=batch_size)
    group = "bench"
    with connect(autocommit=True) as conn:
        truncate_sink(conn)
    ensure_topic(settings)

    produced_done = threading.Event()
    lag_buckets: list[list[float]] = [[] for _ in range(consumers)]
    splits = _split_partitions(settings.partitions, consumers)

    start = time.perf_counter()
    prod = threading.Thread(target=_produce_bench, args=(events, settings, produced_done, rate))
    cons = [
        threading.Thread(
            target=_consume_subset,
            args=(settings, group, splits[i], produced_done, lag_buckets[i]),
        )
        for i in range(consumers)
    ]
    prod.start()
    for c in cons:
        c.start()
    prod.join()
    for c in cons:
        c.join()
    elapsed = time.perf_counter() - start

    lags = sorted(x for bucket in lag_buckets for x in bucket)
    throughput = len(events) / elapsed if elapsed else 0.0
    return throughput, lags


def run_combo(events: list[LogicalEvent], batch_size: int, consumers: int) -> BenchRow:
    # Pass 1: flood for the throughput ceiling (drain rate on a full backlog).
    throughput, _ = _one_pass(events, batch_size, consumers, rate=0.0)
    # Pass 2: pace at half the ceiling — comfortably below the *steady-state* rate
    # (which is lower than the full-batch drain rate) so the consumer keeps up and
    # the lag distribution reflects real processing latency, not backlog age.
    _, lags = _one_pass(events, batch_size, consumers, rate=throughput * 0.5)

    def pct(p: float) -> float:
        if not lags:
            return 0.0
        k = min(len(lags) - 1, int(round(p / 100.0 * (len(lags) - 1))))
        return lags[k]

    return BenchRow(
        batch_size=batch_size,
        consumers=consumers,
        events=len(events),
        throughput=throughput,
        p50_ms=pct(50),
        p95_ms=pct(95),
        p99_ms=pct(99),
    )


def main(argv: list[str] | None = None) -> int:
    p = argparse.ArgumentParser(description="tidal throughput/lag benchmark")
    p.add_argument("--events", type=int, default=100_000)
    p.add_argument("--seed", type=int, default=2026)
    p.add_argument("--batch-sizes", type=int, nargs="*", default=list(BATCH_SIZES))
    p.add_argument("--consumers", type=int, nargs="*", default=list(CONSUMER_COUNTS))
    a = p.parse_args(argv)

    # No duplicates/lateness: measure the clean steady-state pipeline.
    cfg = GeneratorConfig(seed=a.seed, events=a.events, entities=100, days=7)
    events = generate_events(cfg)

    print(f"machine: {platform.platform()}  cpus={_cpu_count()}")
    print(f"workload: {a.events} events, {cfg.entities} entities, {cfg.days} days\n")
    header = (
        f"{'batch':>6} {'consumers':>10} {'events/sec':>12} "
        f"{'p50 ms':>9} {'p95 ms':>9} {'p99 ms':>9}"
    )
    print(header)
    print("-" * len(header))

    rows: list[BenchRow] = []
    for bs in a.batch_sizes:
        for nc in a.consumers:
            if nc > cfg.entities or nc < 1:
                continue
            row = run_combo(events, bs, nc)
            rows.append(row)
            print(
                f"{row.batch_size:>6} {row.consumers:>10} {row.throughput:>12,.0f} "
                f"{row.p50_ms:>9.1f} {row.p95_ms:>9.1f} {row.p99_ms:>9.1f}"
            )

    _print_knee(rows)
    return 0


def _cpu_count() -> int:
    import os

    return os.cpu_count() or 0


def _print_knee(rows: list[BenchRow]) -> None:
    """Report the batch-size knee at the highest consumer count tested."""
    if not rows:
        return
    top = max(r.consumers for r in rows)
    series = sorted((r for r in rows if r.consumers == top), key=lambda r: r.batch_size)
    if len(series) < 2:
        return
    best = max(series, key=lambda r: r.throughput)
    print(
        f"\nknee: at {top} consumers, throughput peaks at batch={best.batch_size} "
        f"({best.throughput:,.0f} ev/s); larger batches stop helping as transaction "
        f"size begins to dominate."
    )


if __name__ == "__main__":
    raise SystemExit(main())
