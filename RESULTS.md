# tidal — measured results

Every number here comes from code in this repo (`bench/`, `chaos/`), not assertion.
Reproduce with `make bench`, `make chaos`, and `make negative-control`.

## Machine

- Windows 11 (26200), 4 logical CPUs, Docker Desktop (Linux engine / WSL2).
- Postgres 16 and Redpanda v24.2.7 as single-node containers on the same host.
- Postgres reached over the host-published port (Docker Desktop's DB networking), which
  is the dominant per-statement-latency cost below — a native-Linux Postgres would be
  materially faster. The numbers are a floor, not a ceiling.

---

## Exactly-once: the negative control

This is the most persuasive artifact in the repo. `make negative-control` runs the same
workload twice through the same replay (drain, rewind the stored offsets to the start,
drain again), once with the correct sink and once with the `broken` one — offsets written
in a *separate* transaction from the data, aggregates applied non-idempotently:

```
correct  consumer after replay: sum=250605.48  expected=250605.48  -> exact [PASS]
broken   consumer after replay: sum=1278686.18 expected=403636.19  -> double-counted
```

The correct sink is penny-exact after a full replay. The broken one — which leans entirely
on the offset commit for exactly-once, then loses that guarantee — more than triples the
total. Same code path, one difference: whether the offset write shares the data
transaction. That single experiment is the whole thesis of the project.

---

## Correctness under faults (`make chaos`)

Each session produces an aggressively duplicated (0.4), reordered (window 64), and late
(0.05) workload to a fresh topic, then injects a random subset of:

- **SIGKILL** the consumer mid-batch (1–3 times),
- **`docker pause`** Postgres, then Redpanda (a partition, from each side),
- **concurrent consumers** on the same partitions (stands in for a rebalance — with offsets
  in the sink there is no Kafka group coordinator to rebalance),
- **offset-rewind replay** of an already-consumed range.

Then it heals, drains to the end of the log, and asserts all six invariants from
`SPEC.md` §6 — exactly, using `Decimal`. Latest run (`--sessions 25 --seed 5000`):

```
session 24/25 seed=5023 faults=pause_broker,concurrent,replay,pause_db,kill: ok
session 25/25 seed=5024 faults=concurrent,kill,replay,pause_db,pause_broker: ok

25/25 sessions green
```

Every session drew a random 2–5 of the five fault types; many, like the two above,
stacked all five in one run. Not one violated an invariant. Full gate:
`make chaos SESSIONS=200`.

---

## Throughput and end-to-end lag (`make bench`)

Producer and consumers run concurrently against a fresh topic; each message carries its
produce wall-clock and the sink records `commit_time − produced_at` per event. Throughput
is measured by flooding (drain rate on a full backlog); lag is measured in a second pass
with the producer paced below the steady-state rate, so the distribution reflects real
processing latency rather than backlog age.

**Honest caveat:** lag is measured from *ingest/produce* time, not the original event time.
Late events are late by construction (the generator pushes their `event_time` into the
past), so measuring from event time would conflate injected lateness with pipeline latency.

Workload: 40,000 events, 100 entities, 7 simulated days.

| batch | consumers | events/sec | p50 ms | p95 ms | p99 ms |
|------:|----------:|-----------:|-------:|-------:|-------:|
|   100 |         1 |      1,211 |  181.8 |  282.0 |  389.2 |
|   100 |         2 |      1,872 |  199.5 |  310.0 |  372.6 |
|   100 |         4 |      3,864 |  265.8 |  410.0 |  831.7 |
|   500 |         1 |      2,314 |  386.5 |  570.9 |  639.3 |
|   500 |         2 |      4,228 |  412.2 |  611.4 |  735.8 |
|   500 |         4 |  **6,429** |  461.1 |  675.4 |  757.2 |
|  2000 |         1 |      4,143 |  519.8 |  820.8 | 1022.3 |
|  2000 |         2 |      4,647 |  591.9 | 1243.8 | 1441.7 |
|  2000 |         4 |      4,146 |  471.1 |  873.5 | 1184.2 |

**Peak: ~6,400 events/sec at p99 end-to-end lag under 0.8 s** (batch 500, 4 consumers).

### The batch-size knee

Throughput climbs from batch 100 → 500 as the fixed per-batch overhead (watermark upserts,
the global-watermark and closed-keys queries, the offset write) amortises over more events.
But at batch 2000 it **regresses** — most starkly at 4 consumers, where 500→2000 *drops*
throughput from 6,429 to 4,146 ev/s. Past the knee, two costs dominate: the transaction
itself gets large (more rows locked for longer), and multiple consumers contend on the same
`daily_agg` rows, so bigger batches mean longer-held row locks and more serialization. The
knee for this workload is **batch ≈ 500**.

Single biggest lever found while building this: collapsing the per-`(day,entity)` aggregate
upsert into one `INSERT … SELECT … GROUP BY … ON CONFLICT` per batch. Before that, a large
batch issued up to N·D upserts and throughput was ~2–3× lower; the hot path is round-trip
bound against Docker Desktop's DB networking, so cutting statements per batch matters most.

---

## Observability (`make observe`, Grafana dashboard in `observability/`)

The consumer exposes Prometheus metrics (`--metrics-port 8001`): per-partition consumer lag,
**watermark skew**, amendment/quarantine counters, and a batch-duration histogram. A Grafana
dashboard (`observability/grafana/.../tidal.json`) charts them; bring the stack up with
`docker compose --profile obs up -d prometheus grafana` and run the consumer with a metrics
port.

Because this repo was built headless, `bench/observe.py` drives the *real* sink and the
*real* instrumentation through the canonical watermark incident and renders the same two
panels the dashboard shows to `observability/observability.svg`:

![watermark skew and amendment rate](observability/observability.svg)

```
watermark skew (h):       .:-+*#@           peak=42.0
amendments (cum)  :              .:-=+*#%@  final=9
```

The story the two series tell together is the point of the whole watermark design:

1. partition 3 stalls → **skew climbs to 42 h** and, because the global watermark is the
   `min` across partitions, window-closing *freezes* — zero amendments, because nothing is
   closing;
2. partition 3 crosses `IDLE_TIMEOUT` and drops out of the `min` → the watermark jumps
   forward, days close, and the late events waiting behind the freeze land as a **burst of
   amendments** (skew falls back at the same time).

That is exactly the incident an interviewer asks about, visible in two lines.

## Analytical mart (`make mart`)

DuckDB attaches to Postgres read-only (its `postgres` extension) and exposes rollup views —
no data copied. Postgres keeps the transactional truth; DuckDB serves analytics, the same
split as `cacheopt`. Sample:

```
daily totals (via DuckDB -> Postgres):
           day        measure     events  entities  amendments
    2020-01-01 58625.799999999996       1191        12          37
    2020-01-02       59591.31           1191        12          38
    2020-01-03 60351.969999999994       1200        12          22
...
amendments=104  quarantined=0
```
