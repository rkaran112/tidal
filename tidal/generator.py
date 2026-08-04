"""Seeded event generator with a ground-truth file.

The generator produces a deterministic set of **logical events** (one unique
``event_id`` each) and writes them to ``ground_truth.jsonl`` — that file is the
exact answer the sink must reproduce. It then derives a **wire stream** from
those logical events by layering on the messy realities a streaming pipeline has
to survive:

* **duplicates** — a message emitted 1-3 times (retries, at-least-once sources),
* **lateness** — an event whose ``event_time`` sits in the past (mobile clients,
  queues), and
* **reordering** — local shuffling within a bounded window (partition skew).

Crucially, none of those touch ground truth: duplicates are the *same* logical
event, and lateness is a property already baked into the logical event's
``event_time``. So the ground-truth line count depends only on the number of
logical events, never on ``--duplicate-rate``. Everything is a pure function of
``--seed``, so two runs are byte-identical.
"""

from __future__ import annotations

import argparse
import json
import time
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from pathlib import Path
from random import Random

from tidal.config import Settings, get_settings
from tidal.kafka import ensure_topic, make_producer

# Fixed epoch for the simulated D-day window. Deterministic, never wall-clock.
SIM_START = datetime(2020, 1, 1, tzinfo=UTC)


@dataclass(frozen=True)
class LogicalEvent:
    """One true event. The sink must reproduce exactly this set, keyed by event_id."""

    event_id: str
    entity_id: str
    event_time: datetime
    measure: Decimal

    def to_json(self) -> str:
        # Sorted keys + Decimal-as-string → byte-stable, exact, no float drift.
        return json.dumps(
            {
                "event_id": self.event_id,
                "entity_id": self.entity_id,
                "event_time": self.event_time.isoformat(),
                "measure": str(self.measure),
            },
            sort_keys=True,
            separators=(",", ":"),
        )


@dataclass(frozen=True)
class GeneratorConfig:
    seed: int = 42
    entities: int = 50
    days: int = 7
    events: int = 10_000
    duplicate_rate: float = 0.0  # P(an event is emitted more than once)
    late_rate: float = 0.0  # P(an event's event_time is pushed into the past)
    late_max_s: int = 3600  # max lateness in seconds
    reorder_window: int = 1  # 1 = no reordering; k = shuffle within blocks of k
    rate: float = 0.0  # events/sec on the wire; 0 = unbounded


def generate_events(cfg: GeneratorConfig) -> list[LogicalEvent]:
    """Deterministically build the logical event set. Pure function of the seed."""
    rng = Random(cfg.seed)
    window_s = cfg.days * 86_400
    cents_scale = Decimal("0.01")
    events: list[LogicalEvent] = []
    for seq in range(cfg.events):
        entity_id = f"entity-{rng.randrange(cfg.entities)}"
        # Nominal event time marches forward across the window with a little jitter,
        # so days fill roughly evenly and multiple entities share each day.
        nominal_s = (seq / cfg.events) * window_s + rng.uniform(0, window_s / cfg.events)
        # Draw the same values every event regardless of knobs, so the base stream
        # (entities, times, measures) is invariant to --late-rate; only the *decision*
        # to apply lateness depends on the knob.
        late_draw = rng.random()
        late_amount_s = rng.uniform(0, cfg.late_max_s)
        lateness_s = late_amount_s if late_draw < cfg.late_rate else 0.0
        event_time = SIM_START + timedelta(seconds=nominal_s - lateness_s)
        # measure as exact cents → Decimal quantized to two places, never a float.
        measure = (Decimal(rng.randrange(1, 10_000)) / Decimal(100)).quantize(cents_scale)
        events.append(
            LogicalEvent(
                event_id=f"evt-{seq:09d}",
                entity_id=entity_id,
                event_time=event_time,
                measure=measure,
            )
        )
    return events


def write_ground_truth(events: list[LogicalEvent], path: Path) -> None:
    """One line per logical event, in event_id order — the sink's exact target."""
    with path.open("w", encoding="utf-8", newline="\n") as fh:
        for ev in events:
            fh.write(ev.to_json())
            fh.write("\n")


def build_wire_stream(events: list[LogicalEvent], cfg: GeneratorConfig) -> list[LogicalEvent]:
    """Derive the messy on-the-wire order: duplicates then bounded reordering.

    A separate PRNG stream (seed+1) so toggling wire knobs never perturbs the
    logical events / ground truth produced from the base seed.
    """
    rng = Random(cfg.seed + 1)

    # Duplicates: same logical event, emitted more than once.
    wire: list[LogicalEvent] = []
    for ev in events:
        copies = 1
        if rng.random() < cfg.duplicate_rate:
            copies = rng.choice([2, 3])
        wire.extend([ev] * copies)

    # Reordering: shuffle within consecutive blocks of `reorder_window`.
    if cfg.reorder_window > 1:
        for start in range(0, len(wire), cfg.reorder_window):
            block = wire[start : start + cfg.reorder_window]
            rng.shuffle(block)
            wire[start : start + cfg.reorder_window] = block

    return wire


def produce(wire: list[LogicalEvent], settings: Settings, cfg: GeneratorConfig) -> int:
    """Produce the wire stream to the topic, keyed by entity_id. Returns count sent."""
    ensure_topic(settings)
    producer = make_producer(settings)
    interval = 1.0 / cfg.rate if cfg.rate > 0 else 0.0
    sent = 0
    for ev in wire:
        producer.produce(
            topic=settings.topic,
            key=ev.entity_id.encode(),
            value=ev.to_json().encode(),
        )
        sent += 1
        if sent % 10_000 == 0:
            producer.poll(0)  # serve delivery callbacks, drain the queue
        if interval:
            time.sleep(interval)
    producer.flush(30)
    return sent


def _parse_args(argv: list[str] | None = None) -> tuple[GeneratorConfig, Path, bool]:
    p = argparse.ArgumentParser(description="tidal seeded event generator")
    p.add_argument("--seed", type=int, default=42)
    p.add_argument("--entities", type=int, default=50)
    p.add_argument("--days", type=int, default=7)
    p.add_argument("--events", type=int, default=10_000)
    p.add_argument("--duplicate-rate", type=float, default=0.0)
    p.add_argument("--late-rate", type=float, default=0.0)
    p.add_argument("--late-max", type=int, default=3600, dest="late_max_s")
    p.add_argument("--reorder-window", type=int, default=1)
    p.add_argument("--rate", type=float, default=0.0, help="events/sec, 0 = unbounded")
    p.add_argument("--ground-truth", type=Path, default=Path("ground_truth.jsonl"))
    p.add_argument(
        "--no-produce",
        action="store_true",
        help="write ground truth only; do not produce to Kafka",
    )
    a = p.parse_args(argv)
    cfg = GeneratorConfig(
        seed=a.seed,
        entities=a.entities,
        days=a.days,
        events=a.events,
        duplicate_rate=a.duplicate_rate,
        late_rate=a.late_rate,
        late_max_s=a.late_max_s,
        reorder_window=a.reorder_window,
        rate=a.rate,
    )
    return cfg, a.ground_truth, a.no_produce


def main(argv: list[str] | None = None) -> None:
    cfg, gt_path, no_produce = _parse_args(argv)
    events = generate_events(cfg)
    write_ground_truth(events, gt_path)
    print(f"generator: {len(events)} logical events -> {gt_path}")
    if no_produce:
        return
    wire = build_wire_stream(events, cfg)
    sent = produce(wire, get_settings(), cfg)
    print(f"generator: produced {sent} wire messages ({sent - len(events)} duplicates)")


if __name__ == "__main__":
    main()
