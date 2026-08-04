"""The transactional sink — one batch, one Postgres transaction.

This is the whole exactly-once mechanism (SPEC.md section 2) in one function.
Every write for a batch — dedupe-insert of raw events, watermark advance,
aggregate deltas, amendments, window closing, and the consumer offset — happens
inside a single ``BEGIN … COMMIT``. Crash anywhere and the transaction rolls
back atomically; on restart the consumer seeks to the offset stored *in this
same transaction*, so the batch replays and the ``ON CONFLICT DO NOTHING`` makes
it a no-op. Data and position can never disagree.

The pieces, in order:

* **dedupe insert** (Phase 2) — ``ON CONFLICT DO NOTHING RETURNING`` collapses
  both replays (PK on source/partition/offset) and logical duplicates
  (UNIQUE event_id). Only genuinely-new rows come back, and only those drive
  aggregates — so exactly-once holds even without the offset write.
* **watermarks** (Phase 3) — per-partition ``max_event_time`` and
  ``watermark = max_event_time − allowed_lateness``; the global watermark is the
  ``min`` over non-idle partitions.
* **aggregates + window closing** (Phase 4) — ``+= delta`` compensating merge,
  and ``closed_at`` set once the global watermark passes a day's end.
* **late arrivals** (Phase 5) — an event whose (day, entity) is already closed
  is applied anyway, bumps ``revision``, and writes an ``amendments`` row;
  beyond the amendment window it is ``quarantine``d instead (and *not* inserted
  into ``events_raw``, so the two tables stay disjoint).

``broken=True`` is the negative control for the chaos harness: it applies
aggregate deltas from the whole batch (not just newly-inserted rows) and writes
the offset in a *separate* transaction — i.e. it leans entirely on the offset
commit for exactly-once and then breaks that guarantee. Under kills it
double-counts. See RESULTS.md.
"""

from __future__ import annotations

from collections import defaultdict
from dataclasses import dataclass
from datetime import date, datetime, timedelta

import psycopg

from tidal.config import Settings
from tidal.models import SinkEvent


@dataclass
class BatchResult:
    inserted: int = 0
    quarantined: int = 0
    amended: int = 0
    closed_days: int = 0
    global_watermark: datetime | None = None


def read_offsets(conn: psycopg.Connection, group: str, topic: str) -> dict[int, int]:
    """The offsets stored in the sink — the only source of truth for where to resume."""
    rows = conn.execute(
        'SELECT partition, "offset" FROM consumer_offsets '
        "WHERE consumer_group = %s AND topic = %s",
        (group, topic),
    ).fetchall()
    return {int(p): int(o) for p, o in rows}


def _values_clause(n_rows: int, n_cols: int) -> str:
    row = "(" + ",".join(["%s"] * n_cols) + ")"
    return ",".join([row] * n_rows)


def _update_watermarks(
    cur: psycopg.Cursor, topic: str, by_partition: dict[int, list[SinkEvent]], lateness_s: int
) -> None:
    for partition, events in by_partition.items():
        batch_max = max(e.event_time for e in events)
        cur.execute(
            """
            INSERT INTO watermarks (topic, partition, max_event_time, watermark, last_seen_at, idle)
            VALUES (%(t)s, %(p)s, %(m)s, %(m)s - make_interval(secs => %(al)s), now(), false)
            ON CONFLICT (topic, partition) DO UPDATE SET
              max_event_time = GREATEST(watermarks.max_event_time, EXCLUDED.max_event_time),
              watermark = GREATEST(watermarks.max_event_time, EXCLUDED.max_event_time)
                          - make_interval(secs => %(al)s),
              last_seen_at = now(),
              idle = false
            """,
            {"t": topic, "p": partition, "m": batch_max, "al": lateness_s},
        )


def _mark_idle(cur: psycopg.Cursor, topic: str, idle_timeout_s: int) -> None:
    """A partition silent longer than IDLE_TIMEOUT stops governing the global watermark.

    Without this, one idle partition freezes ``min(watermarks)`` forever and every
    window stops closing — the classic production incident.
    """
    cur.execute(
        """
        UPDATE watermarks SET idle = true
        WHERE topic = %s AND NOT idle
          AND now() - last_seen_at > make_interval(secs => %s)
        """,
        (topic, idle_timeout_s),
    )


def _global_watermark(cur: psycopg.Cursor, topic: str) -> datetime | None:
    row = cur.execute(
        "SELECT min(watermark) FROM watermarks WHERE topic = %s AND NOT idle", (topic,)
    ).fetchone()
    return row[0] if row else None


def _insert_raw(
    cur: psycopg.Cursor, events: list[SinkEvent], *, dedupe: bool
) -> list[SinkEvent]:
    """Insert raw events; return the ones actually inserted (drives aggregates).

    With ``dedupe`` (the correct path) ``ON CONFLICT DO NOTHING RETURNING`` yields
    only new rows. The broken negative control passes ``dedupe=False`` to pretend
    every batch row is new, so replays double-count.
    """
    if not events:
        return []
    cols = ('source_id', "partition", '"offset"', "event_id", "entity_id", "event_time", "measure")
    flat: list[object] = []
    for e in events:
        flat.extend(
            [e.source_id, e.partition, e.offset, e.event_id, e.entity_id, e.event_time, e.measure]
        )
    sql = (
        f"INSERT INTO events_raw ({', '.join(cols)}) "
        f"VALUES {_values_clause(len(events), len(cols))} "
        "ON CONFLICT DO NOTHING "
        "RETURNING event_id"
    )
    cur.execute(sql, flat)
    inserted_ids = {r[0] for r in cur.fetchall()}
    if not dedupe:
        return events
    # RETURNING yields each inserted event_id once, but the batch may hold several
    # copies of it (a within-batch logical duplicate). Emit exactly one event per
    # inserted id so aggregates count it once — the storage layer already did.
    seen: set[str] = set()
    out: list[SinkEvent] = []
    for e in events:
        if e.event_id in inserted_ids and e.event_id not in seen:
            seen.add(e.event_id)
            out.append(e)
    return out


def _closed_keys(cur: psycopg.Cursor, days: set[date]) -> set[tuple[date, str]]:
    if not days:
        return set()
    rows = cur.execute(
        "SELECT day, entity_id FROM daily_agg "
        "WHERE closed_at IS NOT NULL AND day = ANY(%s)",
        (list(days),),
    ).fetchall()
    return {(r[0], r[1]) for r in rows}


def _apply_on_time(cur: psycopg.Cursor, events: list[SinkEvent]) -> None:
    """Aggregate on-time events and nudge daily_agg by the delta — one statement.

    The whole batch's deltas are grouped by (day, entity) inside a single
    ``INSERT … SELECT … GROUP BY … ON CONFLICT`` rather than a round trip per
    bucket. That collapses the dominant cost in the hot path (see bench/): with
    N entities × D days a large batch previously issued up to N·D upserts.
    """
    if not events:
        return
    placeholders = ",".join(["(%s,%s,%s)"] * len(events))
    flat: list[object] = []
    for e in events:
        flat.extend([e.day, e.entity_id, e.measure])
    cur.execute(
        f"""
        INSERT INTO daily_agg (day, entity_id, sum_measure, event_count, revision)
        SELECT day, entity_id, sum(m::numeric), count(*), 0
        FROM (VALUES {placeholders}) AS v(day, entity_id, m)
        GROUP BY day, entity_id
        ON CONFLICT (day, entity_id) DO UPDATE SET
          sum_measure = daily_agg.sum_measure + EXCLUDED.sum_measure,
          event_count = daily_agg.event_count + EXCLUDED.event_count,
          updated_at = now()
        """,
        flat,
    )


def _apply_late(
    cur: psycopg.Cursor, events: list[SinkEvent], global_wm: datetime | None
) -> int:
    """Compensating merge for events that landed after their day closed.

    One row per late event: bump the aggregate by the delta, increment
    ``revision``, and record an ``amendments`` row so downstream can see the
    number moved and why. O(1) per event — never a rebuild.
    """
    for e in events:
        cur.execute(
            """
            INSERT INTO daily_agg (day, entity_id, sum_measure, event_count, revision)
            VALUES (%s, %s, %s, 1, 1)
            ON CONFLICT (day, entity_id) DO UPDATE SET
              sum_measure = daily_agg.sum_measure + EXCLUDED.sum_measure,
              event_count = daily_agg.event_count + EXCLUDED.event_count,
              revision    = daily_agg.revision + 1,
              updated_at  = now()
            """,
            (e.day, e.entity_id, e.measure),
        )
        lateness = int((global_wm - e.event_time).total_seconds()) if global_wm else None
        cur.execute(
            """
            INSERT INTO amendments (day, entity_id, delta_sum, delta_count, reason,
                                    event_id, lateness_seconds)
            VALUES (%s, %s, %s, 1, 'late_arrival', %s, %s)
            """,
            (e.day, e.entity_id, e.measure, e.event_id, lateness),
        )
    return len(events)


def _close_windows(cur: psycopg.Cursor, global_wm: datetime | None) -> int:
    """Set closed_at on days the global watermark has passed.

    ``watermark`` already subtracts ALLOWED_LATENESS (see _update_watermarks), so
    a day is done once the watermark reaches its end — lateness is applied once,
    not twice. Returns the number of (day, entity) rows newly closed.
    """
    if global_wm is None:
        return 0
    cur.execute(
        """
        UPDATE daily_agg SET closed_at = now()
        WHERE closed_at IS NULL
          AND ((day + 1)::timestamp AT TIME ZONE 'UTC') <= %s
        """,
        (global_wm,),
    )
    return cur.rowcount


def _write_offsets(
    cur: psycopg.Cursor, group: str, topic: str, by_partition: dict[int, list[SinkEvent]]
) -> None:
    for partition, events in by_partition.items():
        max_offset = max(e.offset for e in events)
        cur.execute(
            """
            INSERT INTO consumer_offsets (consumer_group, topic, partition, "offset", updated_at)
            VALUES (%s, %s, %s, %s, now())
            ON CONFLICT (consumer_group, topic, partition) DO UPDATE SET
              "offset" = EXCLUDED."offset", updated_at = now()
            """,
            (group, topic, partition, max_offset),
        )


def apply_batch(
    conn: psycopg.Connection,
    events: list[SinkEvent],
    *,
    group: str,
    settings: Settings,
    broken: bool = False,
) -> BatchResult:
    """Process one poll batch in a single transaction. See module docstring."""
    result = BatchResult()
    if not events:
        return result

    by_partition: dict[int, list[SinkEvent]] = defaultdict(list)
    for e in events:
        by_partition[e.partition].append(e)
    topic = events[0].source_id

    with conn.transaction():
        cur = conn.cursor()
        _update_watermarks(cur, topic, by_partition, settings.allowed_lateness_s)
        _mark_idle(cur, topic, settings.idle_timeout_s)
        global_wm = _global_watermark(cur, topic)
        result.global_watermark = global_wm

        # Split events beyond the amendment window off to quarantine — they are NOT
        # inserted into events_raw, keeping the two tables disjoint (assertion 6).
        window = timedelta(days=settings.amendment_window_days)
        to_insert: list[SinkEvent] = []
        to_quarantine: list[SinkEvent] = []
        for e in events:
            if global_wm is not None and (global_wm - e.event_time) > window:
                to_quarantine.append(e)
            else:
                to_insert.append(e)

        for e in to_quarantine:
            lateness = int((global_wm - e.event_time).total_seconds()) if global_wm else None
            cur.execute(
                """
                INSERT INTO quarantine (event_id, entity_id, event_time, measure, lateness_seconds)
                VALUES (%s, %s, %s, %s, %s)
                ON CONFLICT (event_id) DO NOTHING
                """,
                (e.event_id, e.entity_id, e.event_time, e.measure, lateness),
            )
        result.quarantined = len(to_quarantine)

        newly = _insert_raw(cur, to_insert, dedupe=not broken)
        result.inserted = len(newly)

        closed = _closed_keys(cur, {e.day for e in newly})
        on_time = [e for e in newly if (e.day, e.entity_id) not in closed]
        late = [e for e in newly if (e.day, e.entity_id) in closed]
        _apply_on_time(cur, on_time)
        result.amended = _apply_late(cur, late, global_wm)

        result.closed_days = _close_windows(cur, global_wm)

        if not broken:
            _write_offsets(cur, group, topic, by_partition)

    # Negative control: the offset write lives in its own transaction. A crash
    # between the two commits leaves data committed but the offset stale → replay
    # re-applies the (non-idempotent) deltas → double count. This is the failure
    # the whole design exists to prevent.
    if broken:
        with conn.transaction():
            _write_offsets(conn.cursor(), group, topic, by_partition)

    return result
