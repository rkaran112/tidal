"""Phase 8: metrics counters advance, and the DuckDB mart reconciles with the sink."""

from __future__ import annotations

from decimal import Decimal
from pathlib import Path

import pytest
from prometheus_client import REGISTRY

from tidal import metrics
from tidal.consumer import run
from tidal.db import connect
from tidal.generator import (
    GeneratorConfig,
    build_wire_stream,
    generate_events,
    produce,
    write_ground_truth,
)
from tidal.harness import fresh_settings, truncate_sink
from tidal.sink import BatchResult
from tidal.verify import load_ground_truth


def test_metrics_record_batch_advances_counters() -> None:
    def val(name: str) -> float:
        return REGISTRY.get_sample_value(name) or 0.0

    b0 = val("tidal_batches_total")
    e0 = val("tidal_events_inserted_total")
    a0 = val("tidal_amendments_total")
    metrics.record_batch(BatchResult(inserted=5, amended=2, quarantined=1), 0.01)
    assert val("tidal_batches_total") == b0 + 1
    assert val("tidal_events_inserted_total") == e0 + 5
    assert val("tidal_amendments_total") == a0 + 2


def test_mart_reconciles_with_sink(require_kafka, require_db, tmp_path: Path) -> None:
    duckdb_pg = pytest.importorskip("duckdb")  # noqa: F841
    from tidal import mart

    settings = fresh_settings(batch_size=500)
    gt = tmp_path / "gt.jsonl"
    cfg = GeneratorConfig(seed=11, events=3000, entities=10, days=4, duplicate_rate=0.2)
    events = generate_events(cfg)
    write_ground_truth(events, gt)
    produce(build_wire_stream(events, cfg), settings, cfg)
    with connect(autocommit=True) as conn:
        truncate_sink(conn)
    run(settings, group="mart-test", drain=True)

    try:
        con = mart.open_mart()
    except Exception as exc:  # noqa: BLE001 — postgres extension may be unavailable offline
        pytest.skip(f"duckdb postgres extension unavailable: {exc}")

    summary = mart.summarize(con)
    # DuckDB is the analytical layer and returns aggregates as float; reconcile to
    # cents (the exact-Decimal guarantee lives in Postgres, asserted by verify.py).
    mart_total = round(sum(float(row[1]) for row in summary.daily_totals), 2)
    expected = float(sum((e.measure for e in load_ground_truth(gt)), Decimal(0)))
    assert abs(mart_total - expected) < 0.01
