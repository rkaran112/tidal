# tidal

[![ci](https://github.com/rkaran112/tidal/actions/workflows/ci.yml/badge.svg)](https://github.com/rkaran112/tidal/actions/workflows/ci.yml)
[![pages](https://github.com/rkaran112/tidal/actions/workflows/pages.yml/badge.svg)](https://github.com/rkaran112/tidal/actions/workflows/pages.yml)

**Live site: [rkaran112.github.io/tidal](https://rkaran112.github.io/tidal/)** has an interactive crash-and-replay demo,
plus chaos, negative-control and benchmark results re-run against real Redpanda + Postgres on every push.

Exactly-once streaming ingestion: a Kafka-compatible source (Redpanda) feeding Python
consumers that land events in a transactional Postgres sink, with event-time watermarks
and compensating merges for late data. No Flink, no Spark — the delivery semantics *are*
the project, so they are built from first principles.

See [`SPEC.md`](./SPEC.md) for the full design and phased build plan.

## The two ideas

1. **Offsets live in the sink, not in Kafka.** Data and consumer position advance in one
   Postgres transaction, so a consumer dying mid-batch replays without double counting.
   This sidesteps the dual-write problem instead of pretending two systems can be ordered.
2. **Watermarks decide when a day is done.** `global_watermark = min(partition_watermarks)`,
   with idle-partition detection so one silent partition can't freeze every window. Late
   events are corrected via an O(1) compensating merge (`+ delta`, never a rebuild), with a
   full `amendments` audit trail.

## Quickstart (dev)

Requires Docker and [uv](https://github.com/astral-sh/uv). On Windows, `uv` is invoked as
`python -m uv`; use Git Bash for the `make` targets or run the underlying commands directly.

```bash
cp .env.example .env
make up          # start Redpanda + Postgres, wait for health
make migrate     # create the sink schema
make smoke       # Phase 0 done-check: produce and consume one message
make check       # ruff + mypy + pytest
```

## Status

All eight phases from `SPEC.md` are built and verified — measured numbers in
[`RESULTS.md`](./RESULTS.md).

- **Phase 0-1** — scaffold, CI, and the seeded generator with a deterministic `ground_truth.jsonl`.
- **Phase 2** — consumer with manual assignment + offsets stored in the sink; one transaction
  covers dedupe-insert (replay + logical-duplicate), aggregates, and the offset write.
- **Phase 3** — per-partition watermarks; global = `min` over non-idle; idle-partition handling.
- **Phase 4-5** — `+= delta` daily aggregates, window closing, late-arrival compensating merge
  with an `amendments` audit trail, and `quarantine` beyond the amendment window.
- **Phase 6** — chaos fault harness (`make chaos`) + the deterministic negative control.
- **Phase 7** — throughput / end-to-end lag benchmark (`make bench`).
- **Phase 8** — DuckDB analytical mart (`make mart`) and Prometheus + Grafana observability
  (`make observe`).

```bash
make up && make migrate            # infra + schema
uv run python -m tidal.generator --events 10000 --duplicate-rate 0.3 \
    --late-rate 0.1 --reorder-window 32 --seed 42   # produce a workload + ground truth
uv run python -m tidal.consumer --drain            # sink it exactly-once
make bench          # throughput + lag table
make chaos          # fault harness (SESSIONS=200 for the full gate)
make negative-control
```

## Ports

| Service  | Container | Host  |
|----------|-----------|-------|
| Redpanda | 29092     | 9092  |
| Postgres | 5432      | 5433  |

Host ports are offset (5433) to avoid colliding with a local Postgres.
