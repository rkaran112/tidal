"""End-to-end sink correctness (Phases 2, 4, 5) without fault injection.

Each test produces a seeded workload to a throwaway topic, truncates the sink,
drains the consumer, and asserts the sink reproduces ground truth exactly. Kills
and partitions are exercised separately by the chaos harness.
"""

from __future__ import annotations

from decimal import Decimal
from pathlib import Path

import pytest

from tidal.consumer import run
from tidal.db import connect
from tidal.generator import (
    GeneratorConfig,
    build_wire_stream,
    generate_events,
    produce,
    write_ground_truth,
)
from tidal.harness import end_offsets, fresh_settings, truncate_sink
from tidal.verify import load_ground_truth, verify_sink


@pytest.fixture(autouse=True)
def _infra(require_kafka, require_db):
    """All tests in this module need both Redpanda and Postgres."""


def _run_workload(cfg: GeneratorConfig, gt_path: Path, **settings_overrides: object):
    settings = fresh_settings(**settings_overrides)
    events = generate_events(cfg)
    write_ground_truth(events, gt_path)
    produce(build_wire_stream(events, cfg), settings, cfg)
    with connect(autocommit=True) as conn:
        truncate_sink(conn)
    run(settings, group="g", drain=True)
    return settings


def test_clean_run_reproduces_ground_truth_exactly(tmp_path: Path) -> None:
    """Phase 2 + 4: dedupe (duplicates + reordering) and exact daily aggregates."""
    gt = tmp_path / "gt.jsonl"
    cfg = GeneratorConfig(
        seed=1, events=4000, entities=20, days=4, duplicate_rate=0.3, reorder_window=16
    )
    settings = _run_workload(cfg, gt, batch_size=500)

    with connect(autocommit=True) as conn:
        report = verify_sink(
            conn,
            load_ground_truth(gt),
            topic=settings.topic,
            end_offsets=end_offsets(settings),
            group="g",
        )
    assert report.ok, report.failures


def test_late_arrivals_still_match_and_produce_amendments(tmp_path: Path) -> None:
    """Phase 5: events pushed ~2 days late land after their day closed → amendments,
    corrected by the compensating merge so the totals still match exactly."""
    gt = tmp_path / "gt.jsonl"
    cfg = GeneratorConfig(
        seed=2,
        events=5000,
        entities=20,
        days=5,
        late_rate=0.1,
        late_max_s=2 * 86_400,
        reorder_window=32,
    )
    settings = _run_workload(cfg, gt, batch_size=400, allowed_lateness_s=300)

    with connect(autocommit=True) as conn:
        report = verify_sink(
            conn,
            load_ground_truth(gt),
            topic=settings.topic,
            end_offsets=end_offsets(settings),
            group="g",
        )
        amendments = conn.execute("SELECT count(*) FROM amendments").fetchone()[0]
        quarantined = conn.execute("SELECT count(*) FROM quarantine").fetchone()[0]

    assert report.ok, report.failures
    assert amendments > 0, "late arrivals after close should have written amendment rows"
    assert quarantined == 0, "2-day lateness is inside the 7-day amendment window"


def test_quarantine_beyond_amendment_window(tmp_path: Path) -> None:
    """Phase 5: with a 1-day amendment window, sufficiently late events are
    quarantined (not in events_raw), and the two tables partition the input."""
    gt = tmp_path / "gt.jsonl"
    cfg = GeneratorConfig(
        seed=3,
        events=5000,
        entities=15,
        days=6,
        late_rate=0.15,
        late_max_s=5 * 86_400,  # up to 5 days late; window is 1 day
        reorder_window=16,
    )
    settings = _run_workload(cfg, gt, batch_size=400, amendment_window_days=1)

    events = load_ground_truth(gt)
    with connect(autocommit=True) as conn:
        raw = conn.execute(
            "SELECT count(*) FROM events_raw WHERE source_id = %s", (settings.topic,)
        ).fetchone()[0]
        quar = conn.execute("SELECT count(*) FROM quarantine").fetchone()[0]
        overlap = conn.execute(
            "SELECT count(*) FROM events_raw r JOIN quarantine q ON r.event_id = q.event_id"
        ).fetchone()[0]
        agg_sum = conn.execute(
            "SELECT coalesce(sum(sum_measure),0) FROM daily_agg"
        ).fetchone()[0]
        raw_sum = conn.execute(
            "SELECT coalesce(sum(measure),0) FROM events_raw WHERE source_id = %s",
            (settings.topic,),
        ).fetchone()[0]

    assert quar > 0, "5-day lateness against a 1-day window should quarantine some events"
    assert overlap == 0, "events_raw and quarantine must be disjoint (assertion 6)"
    # Every distinct logical event either landed in events_raw or was quarantined.
    assert raw + quar == len({e.event_id for e in events})
    # Aggregates reconcile exactly with the raw rows they were built from.
    assert isinstance(agg_sum, Decimal) and agg_sum == raw_sum
