"""Ground-truth loading and the sink invariants.

Correctness in this project is never eyeballed: the generator writes exactly the
logical events it produced to ``ground_truth.jsonl``, and here we recompute what
the sink *must* contain and assert it, exactly. ``Decimal`` throughout — the sum
assertions are exact equality, so a single float anywhere would make them flaky.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import date, datetime
from decimal import Decimal
from pathlib import Path

import psycopg


def _scalar(conn: psycopg.Connection, sql: str, params: tuple[object, ...] = ()) -> object:
    row = conn.execute(sql, params).fetchone()
    assert row is not None
    return row[0]


@dataclass(frozen=True)
class GroundTruthEvent:
    event_id: str
    entity_id: str
    event_time: datetime
    measure: Decimal


def load_ground_truth(path: Path) -> list[GroundTruthEvent]:
    import json

    out: list[GroundTruthEvent] = []
    for line in path.read_text(encoding="utf-8").splitlines():
        if not line:
            continue
        d = json.loads(line)
        out.append(
            GroundTruthEvent(
                event_id=d["event_id"],
                entity_id=d["entity_id"],
                event_time=datetime.fromisoformat(d["event_time"]),
                measure=Decimal(d["measure"]),
            )
        )
    return out


def expected_count(events: list[GroundTruthEvent]) -> int:
    return len({e.event_id for e in events})


def expected_daily_agg(
    events: list[GroundTruthEvent],
) -> dict[tuple[date, str], tuple[Decimal, int]]:
    """The (day, entity) → (sum, count) the sink must reproduce to the last decimal."""
    agg: dict[tuple[date, str], tuple[Decimal, int]] = {}
    seen: set[str] = set()
    for e in events:
        if e.event_id in seen:  # ground truth is already distinct, but be defensive
            continue
        seen.add(e.event_id)
        key = (e.event_time.date(), e.entity_id)
        s, c = agg.get(key, (Decimal(0), 0))
        agg[key] = (s + e.measure, c + 1)
    return agg


@dataclass
class VerifyReport:
    ok: bool
    failures: list[str]

    def __bool__(self) -> bool:
        return self.ok


def verify_sink(
    conn: psycopg.Connection,
    ground_truth: list[GroundTruthEvent],
    *,
    topic: str,
    end_offsets: dict[int, int] | None = None,
    group: str | None = None,
) -> VerifyReport:
    """Assert the six invariants from SPEC.md section 6 against a drained sink.

    Assumes no quarantine (late arrivals within the amendment window); when
    quarantine is active which events land in daily_agg is timing-dependent and
    the exact-equality assertions no longer have a fixed answer.
    """
    failures: list[str] = []

    # 1. events_raw holds exactly the distinct logical events.
    raw_count = _scalar(conn, "SELECT count(*) FROM events_raw WHERE source_id = %s", (topic,))
    exp_count = expected_count(ground_truth)
    if raw_count != exp_count:
        failures.append(f"[1] events_raw count {raw_count} != distinct ground-truth {exp_count}")

    # 2. Total sum is exact.
    got_sum = _scalar(conn, "SELECT coalesce(sum(sum_measure), 0) FROM daily_agg")
    exp_sum = sum((e.measure for e in ground_truth), Decimal(0))
    if got_sum != exp_sum:
        failures.append(f"[2] sum(daily_agg) {got_sum} != ground-truth sum {exp_sum}")

    # 3. Every (day, entity) bucket matches exactly.
    exp_agg = expected_daily_agg(ground_truth)
    rows = conn.execute(
        "SELECT day, entity_id, sum_measure, event_count, revision FROM daily_agg"
    ).fetchall()
    got_agg = {(r[0], r[1]): (r[2], r[3]) for r in rows}
    revisions = {(r[0], r[1]): r[4] for r in rows}
    if got_agg != exp_agg:
        missing = set(exp_agg) - set(got_agg)
        extra = set(got_agg) - set(exp_agg)
        mism = [k for k in exp_agg.keys() & got_agg.keys() if exp_agg[k] != got_agg[k]]
        failures.append(
            f"[3] daily_agg mismatch: {len(missing)} missing, {len(extra)} extra, "
            f"{len(mism)} differing buckets"
        )

    # 4. consumer_offsets == topic end offsets.
    if end_offsets is not None and group is not None:
        stored = {
            int(p): int(o)
            for p, o in conn.execute(
                'SELECT partition, "offset" FROM consumer_offsets '
                "WHERE consumer_group = %s AND topic = %s",
                (group, topic),
            ).fetchall()
        }
        for p, high in end_offsets.items():
            if high == 0:
                continue  # empty partition never committed
            if stored.get(p) != high - 1:
                failures.append(
                    f"[4] partition {p} stored offset {stored.get(p)} != end {high - 1}"
                )

    # 5. amendments count per (day, entity) == its revision (each amendment bumps revision once).
    amend_rows = conn.execute(
        "SELECT day, entity_id, count(*) FROM amendments GROUP BY day, entity_id"
    ).fetchall()
    amend_counts = {(r[0], r[1]): r[2] for r in amend_rows}
    for key, n in amend_counts.items():
        if revisions.get(key, 0) != n:
            failures.append(
                f"[5] {key} revision {revisions.get(key)} != amendment rows {n}"
            )

    # 6. events_raw and quarantine are disjoint.
    overlap = _scalar(
        conn, "SELECT count(*) FROM events_raw r JOIN quarantine q ON r.event_id = q.event_id"
    )
    if overlap:
        failures.append(f"[6] {overlap} events in both events_raw and quarantine")

    return VerifyReport(ok=not failures, failures=failures)
