# tidal: Build Spec

**Save this as `SPEC.md` in the repo root before writing any code.**
Point Claude Code at it with: `read SPEC.md and implement Phase 0`. One phase at a time.

---

## 0. Instructions for the coding agent

You are building a streaming ingestion pipeline that reads events from Kafka and lands them in an analytical
store such that **every event is counted exactly once**, even when the consumer is killed mid-batch, and
such that **events arriving late still correct yesterday's totals** without rebuilding them.

Hard rules for this repo:

1. **No Flink, no Spark, no Beam, no dbt.** Python consumers only. The delivery semantics are the project;
   importing a framework that already solved them removes the thing being demonstrated.
2. **Correctness is asserted against a ground truth file, not eyeballed.** The generator writes exactly what
   it produced; the harness compares the sink to it, exactly, every run.
3. **Redpanda instead of Apache Kafka** in `docker compose`. Same protocol, one container, no ZooKeeper or
   KRaft ceremony. Say "Kafka-compatible" and move on.
4. Every number comes from `bench/`. mypy and ruff in CI.

---

## 1. Resume contract

| Claim | Proof |
|---|---|
| Streaming pipeline (Kafka to Python consumers to an analytical sink) with **exactly-once semantics**, using idempotent upserts keyed on `(source_id, offset)` and **transactional offset commits**, so a consumer dying mid-batch replays without double counting | `make chaos` asserts sink totals equal ground truth |
| Out-of-order and late events handled with **event-time windowing and watermarks**, correcting already-materialised daily aggregates through a **compensating merge** instead of a full rebuild | late-arrival test suite plus the `amendments` audit table |
| **XX,XXX events/sec** at **p99 end-to-end lag under Xs** on a seeded replay | `make bench` prints throughput and lag percentiles |
| Correctness checked by a **duplicate-and-reorder fault harness** | `make chaos SESSIONS=200` |

---

## 2. The two ideas this project is built around

### Idea one: store your offsets in the sink, not in Kafka

The standard consumer loop is:

```
poll a batch -> write it to the database -> commit the offset to Kafka
```

There is a gap between the write and the commit. Die in that gap and the next consumer re-reads the batch
and writes it again. Double count. Move the commit before the write and you get the opposite failure: die
and the batch is lost forever. There is no ordering of two independent systems that fixes this. This is the
**dual-write problem**, and it is the same problem the transactional outbox solves in `relay`, seen from the
other end.

The fix is to stop having two systems. **Write the offsets into the same database, in the same
transaction, as the data.**

```sql
BEGIN;
  INSERT INTO events_raw (...) VALUES (...) ON CONFLICT (source_id, partition, "offset") DO NOTHING;
  INSERT INTO consumer_offsets (topic, partition, "offset", updated_at)
    VALUES ($1,$2,$3,now())
    ON CONFLICT (topic, partition) DO UPDATE SET "offset" = EXCLUDED."offset", updated_at = now();
COMMIT;
```

On startup the consumer reads `consumer_offsets` and calls `seek()` to that position, ignoring whatever
Kafka thinks it has committed. Now data and position advance atomically. Crash anywhere and you resume from
exactly the last committed batch. Combined with the `ON CONFLICT DO NOTHING` on `(source_id, partition,
offset)`, a replayed batch is a no-op.

This is conceptually how Flink's transactional sinks work, and being able to explain it from first
principles is worth more than being able to name the Flink API.

### Idea two: watermarks, and why you cannot just wait

Events carry two times: **event time** (when it happened) and **processing time** (when you saw it). They
differ because of mobile clients, retries, network queues and partition skew. So when do you declare
"Tuesday is done and I can publish Tuesday's totals"?

A **watermark** is the pipeline's assertion: *I do not expect any more events with event time before W.*

```
partition_watermark = max_event_time_seen_in_partition - allowed_lateness
global_watermark    = min(partition_watermarks)      # the slowest partition governs
```

The `min` is what makes it correct and also what makes it fragile: **one idle partition freezes the global
watermark forever** and every window stops closing. This is the classic production incident. Handle it: if a
partition has produced nothing for `IDLE_TIMEOUT`, mark it idle and exclude it from the `min`, then include
it again on its next event. Put this in the README. It is the detail that tells an interviewer you have
thought past the tutorial.

When an event arrives *after* its window's watermark has passed, you do not rebuild the day. You compute a
delta and apply a **compensating merge**.

---

## 3. Architecture

```
  +-------------------+      +-------------+      +----------------------------------+
  |  generator        |      |  Redpanda   |      |   consumer (N instances)          |
  |  seeded PRNG      |----->|  topic:     |----->|   1. poll batch                   |
  |  duplicates       |      |  events     |      |   2. BEGIN                        |
  |  late events      |      |  keyed by   |      |   3. upsert raw (dedupe)          |
  |  reordering       |      |  entity_id  |      |   4. update watermarks            |
  |                   |      +-------------+      |   5. apply aggregate deltas       |
  |  writes           |                           |   6. write offsets                |
  |  ground_truth.jsonl                           |   7. COMMIT                       |
  +-------------------+                           +---------------+------------------+
                                                                  |
                                     +----------------------------v-----------------+
                                     |  PostgreSQL                                   |
                                     |    events_raw     (dedupe key)                |
                                     |    consumer_offsets                           |
                                     |    watermarks                                 |
                                     |    daily_agg      (revision counter)          |
                                     |    amendments     (audit of every correction) |
                                     |    quarantine     (too late to amend)         |
                                     +----------------------+------------------------+
                                                            |
                                                   +--------v---------+
                                                   |  DuckDB mart     |
                                                   |  analytical reads|
                                                   +------------------+
```

Postgres holds the transactional truth because the exactly-once story needs real transactions. DuckDB
attaches to it for the analytical side, which is also a nice callback to `cacheopt` if you are asked how
the two projects relate.

---

## 4. Schema

```sql
CREATE TABLE events_raw (
  source_id   TEXT        NOT NULL,          -- topic
  partition   INT         NOT NULL,
  "offset"    BIGINT      NOT NULL,
  event_id    TEXT        NOT NULL,
  entity_id   TEXT        NOT NULL,
  event_time  TIMESTAMPTZ NOT NULL,
  ingest_time TIMESTAMPTZ NOT NULL DEFAULT now(),
  measure     NUMERIC     NOT NULL,
  payload     JSONB,
  PRIMARY KEY (source_id, partition, "offset")     -- the dedupe key
);
CREATE INDEX ON events_raw (entity_id, event_time);

CREATE TABLE consumer_offsets (
  consumer_group TEXT NOT NULL, topic TEXT NOT NULL, partition INT NOT NULL,
  "offset" BIGINT NOT NULL, updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
  PRIMARY KEY (consumer_group, topic, partition)
);

CREATE TABLE watermarks (
  topic TEXT NOT NULL, partition INT NOT NULL,
  max_event_time TIMESTAMPTZ NOT NULL, watermark TIMESTAMPTZ NOT NULL,
  last_seen_at TIMESTAMPTZ NOT NULL DEFAULT now(), idle BOOLEAN NOT NULL DEFAULT false,
  PRIMARY KEY (topic, partition)
);

CREATE TABLE daily_agg (
  day DATE NOT NULL, entity_id TEXT NOT NULL,
  sum_measure NUMERIC NOT NULL DEFAULT 0,
  event_count BIGINT  NOT NULL DEFAULT 0,
  revision    INT     NOT NULL DEFAULT 0,      -- bumped on every amendment
  closed_at   TIMESTAMPTZ,                     -- set when the watermark passed the day
  updated_at  TIMESTAMPTZ NOT NULL DEFAULT now(),
  PRIMARY KEY (day, entity_id)
);

CREATE TABLE amendments (                      -- audit trail: what changed after close, and why
  id BIGSERIAL PRIMARY KEY, day DATE NOT NULL, entity_id TEXT NOT NULL,
  delta_sum NUMERIC NOT NULL, delta_count BIGINT NOT NULL,
  reason TEXT NOT NULL, event_id TEXT, lateness_seconds BIGINT,
  applied_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE quarantine (                      -- beyond the amendment window
  event_id TEXT PRIMARY KEY, entity_id TEXT, event_time TIMESTAMPTZ,
  measure NUMERIC, lateness_seconds BIGINT, quarantined_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
```

The compensating merge, which is the mechanism behind the second resume bullet:

```sql
INSERT INTO daily_agg (day, entity_id, sum_measure, event_count, revision)
VALUES ($day, $entity, $delta_sum, $delta_count, 1)
ON CONFLICT (day, entity_id) DO UPDATE
  SET sum_measure = daily_agg.sum_measure + EXCLUDED.sum_measure,
      event_count = daily_agg.event_count + EXCLUDED.event_count,
      revision    = daily_agg.revision + 1,
      updated_at  = now();
```

Note it is `+ EXCLUDED`, not `= EXCLUDED`. The aggregate is never recomputed from scratch; it is nudged by a
delta. That is O(1) per late event instead of O(day). Every amendment applied after `closed_at` also writes
an `amendments` row, so a downstream consumer can see that Tuesday's number moved and why.

This is only safe because the delta application, the raw insert and the offset write are in one transaction.
Applying a delta twice would corrupt the total silently, which is exactly what the chaos harness checks.

---

## 5. Build phases

### Phase 0: scaffold
`docker compose` with Redpanda, Postgres 16, generator, consumer. Alembic, pytest, ruff, mypy, CI.
**Done when:** `make up` starts everything and a smoke test produces and consumes one message.

### Phase 1: seeded generator with ground truth
Emits events for E entities over D simulated days. Configurable knobs:
`--duplicate-rate` (each event emitted 1 to 3 times), `--late-rate` and `--late-max` (event_time pushed into
the past), `--reorder-window` (shuffle within k messages), `--rate` (events/sec), `--seed`.

It writes `ground_truth.jsonl`: one line per **logical** event (deduplicated by `event_id`), which is the
answer the sink must reproduce exactly.
**Done when:** two runs with the same seed produce byte-identical ground truth, and the ground truth line
count is independent of `--duplicate-rate`.

### Phase 2: consumer with transactional offsets
Manual partition assignment, `enable_auto_commit=False`, seek to the offset stored in `consumer_offsets` at
startup. The batch loop is exactly the transaction in section 2.
**Done when:** a test consumes 10,000 events, `SIGKILL`s the consumer at a random point, restarts, and
asserts `SELECT count(*) FROM events_raw` equals the ground truth count exactly. Loop it 50 times with
different kill points.

### Phase 3: watermarks
Per-partition `max_event_time` and watermark, persisted in the same transaction. Global watermark as the
`min` over non-idle partitions. Idle-partition detection with `IDLE_TIMEOUT`.
**Done when:** a test with 4 partitions where one goes silent shows windows continuing to close, and a test
where the idle partition resumes shows the global watermark correctly dropping back.

### Phase 4: aggregates and window closing
Apply deltas to `daily_agg` on every batch. When the global watermark passes the end of a day plus
`ALLOWED_LATENESS`, set `closed_at`.
**Done when:** with zero late events, `daily_agg` matches an aggregate computed directly from
`ground_truth.jsonl` to the last decimal.

### Phase 5: late arrivals and compensating merge
Event arrives with `event_time` before its day's `closed_at`: apply the delta, bump `revision`, write an
`amendments` row with the lateness in seconds. Beyond `AMENDMENT_WINDOW` (start at 7 days): send it to
`quarantine` and emit a metric, because silently amending a quarter-old number is worse than refusing.
**Done when:** with `--late-rate 0.1`, `daily_agg` still matches ground truth exactly, `amendments` has one
row per late event that landed after close, and `revision` counts match.

### Phase 6: fault harness
`chaos/runner.py`, seeded per session:
- `SIGKILL` the consumer at random points, including mid-transaction
- `docker pause` / `unpause` Postgres (partition)
- `docker pause` Redpanda
- force a consumer group rebalance mid-batch (this is the one that catches partition-assignment bugs)
- replay an already-consumed offset range by hand
- duplicate and reorder aggressively at the generator

Then heal, drain to the end of the topic, and assert:

```
1. count(events_raw)                    == count(distinct event_id in ground_truth)
2. sum(daily_agg.sum_measure)           == sum over ground_truth, exactly
3. per (day, entity): daily_agg         == ground_truth aggregate, exactly
4. consumer_offsets                     == topic end offsets
5. amendments rows                      == count of events that arrived after their day closed
6. no event in both events_raw and quarantine
```

Use `Decimal` throughout, never float. Assertion 2 is exact equality; float drift would make it flaky and
you would learn the wrong lesson.

**Negative control, mandatory:** move the offset commit out of the transaction into a separate one and
confirm assertion 1 fails under kills. Record it in `RESULTS.md`. That single experiment is the most
persuasive artifact in the repo.

**Done when:** `make chaos SESSIONS=200` is green and the negative control was observed to fail.

### Phase 7: throughput and lag benchmark
Seeded replay of M events (start at 5 million). Measure:
- sustained throughput in events/sec
- **end-to-end lag** = `sink_commit_time - ingest_time`, at p50/p95/p99
- a sweep of batch size (100 / 500 / 2000) and consumer count (1 / 2 / 4)

Print a table. Record the machine spec. Expect a batch-size knee where bigger batches stop helping because
transaction size dominates; find it and write it down. Note honestly in `RESULTS.md` that lag is measured
from ingest time, not from the original event time, since late events are late by construction.

**Done when:** `make bench` prints the table and it is in `RESULTS.md`.

### Phase 8: DuckDB mart and observability
DuckDB attached to Postgres for analytical reads, plus a small mart view. Prometheus metrics: consumer lag
per partition, watermark skew, amendment rate, quarantine count, batch duration histogram.
**Done when:** a Grafana screenshot of watermark skew and amendment rate is in `RESULTS.md`.

---

## 6. Definition of done

- [ ] `make chaos SESSIONS=200` green, negative control observed failing
- [ ] Kill-and-restart loop passes 50 times with exact count equality
- [ ] Idle-partition handling tested in both directions
- [ ] `Decimal` everywhere in the aggregate path
- [ ] `make bench` table in `RESULTS.md` with hardware and the batch-size knee
- [ ] `amendments` and `quarantine` both exercised by tests

---

## 7. Questions an interviewer will ask

1. *Is exactly-once possible in streaming?* Not as delivery. As an effect, yes, if the sink is transactional
   or idempotent. Same answer as `relay`, which is a nice thing to point out.
2. *Why store offsets in the sink rather than in Kafka?* The dual-write problem. Be able to draw the gap.
3. *Kafka has a transactional producer. Why not use it?* It gives exactly-once between Kafka topics. The
   moment your sink is an external database, you are back to needing an idempotent or transactional write.
4. *What ordering does Kafka guarantee?* Per partition only. Which is why the key choice matters, and why a
   global watermark has to be a `min` across partitions.
5. *What happens when one partition goes idle?* The incident question. Answer it in detail.
6. *Why not just rebuild the day when a late event arrives?* O(day) versus O(1), and rebuilds make
   downstream numbers move with no audit trail. Point at `amendments`.
7. *How do you know the amendment was applied once and not twice?* One transaction with the offset write.
8. *What is your throughput ceiling and what is the bottleneck?* Cite your own benchmark and the batch-size
   knee.
