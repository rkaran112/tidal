"""Phase 1 done-checks for the seeded generator (no infra required)."""

from __future__ import annotations

from decimal import Decimal

from tidal.generator import (
    GeneratorConfig,
    build_wire_stream,
    generate_events,
    write_ground_truth,
)


def test_ground_truth_is_byte_identical_across_runs(tmp_path) -> None:
    cfg = GeneratorConfig(seed=1234, events=2000, late_rate=0.1, duplicate_rate=0.3)
    a = tmp_path / "a.jsonl"
    b = tmp_path / "b.jsonl"
    write_ground_truth(generate_events(cfg), a)
    write_ground_truth(generate_events(cfg), b)
    assert a.read_bytes() == b.read_bytes()


def test_line_count_independent_of_duplicate_rate(tmp_path) -> None:
    base = GeneratorConfig(seed=7, events=3000, duplicate_rate=0.0)
    dup = GeneratorConfig(seed=7, events=3000, duplicate_rate=0.5)
    p0 = tmp_path / "d0.jsonl"
    p1 = tmp_path / "d1.jsonl"
    write_ground_truth(generate_events(base), p0)
    write_ground_truth(generate_events(dup), p1)
    # Duplicates live on the wire, not in ground truth: identical logical events.
    assert p0.read_bytes() == p1.read_bytes()
    assert p0.read_text().count("\n") == 3000


def test_event_ids_are_unique_and_ground_truth_dedup_is_a_noop() -> None:
    cfg = GeneratorConfig(seed=99, events=5000, duplicate_rate=0.4)
    events = generate_events(cfg)
    ids = [e.event_id for e in events]
    assert len(set(ids)) == len(ids) == 5000


def test_duplicates_appear_on_the_wire_but_are_same_logical_events() -> None:
    cfg = GeneratorConfig(seed=3, events=1000, duplicate_rate=0.5)
    events = generate_events(cfg)
    wire = build_wire_stream(events, cfg)
    # More messages than logical events, but no new event_ids introduced.
    assert len(wire) > len(events)
    assert {e.event_id for e in wire} == {e.event_id for e in events}


def test_reorder_window_permutes_but_preserves_the_multiset() -> None:
    cfg = GeneratorConfig(seed=5, events=500, reorder_window=16)
    events = generate_events(cfg)
    ordered = build_wire_stream(events, GeneratorConfig(seed=5, events=500, reorder_window=1))
    shuffled = build_wire_stream(events, cfg)
    assert [e.event_id for e in ordered] != [e.event_id for e in shuffled]
    assert sorted(e.event_id for e in ordered) == sorted(e.event_id for e in shuffled)


def test_measure_is_decimal_two_places() -> None:
    events = generate_events(GeneratorConfig(seed=1, events=200))
    for e in events:
        assert isinstance(e.measure, Decimal)
        assert e.measure.as_tuple().exponent == -2


def test_lateness_pushes_event_time_into_the_past() -> None:
    on_time = generate_events(GeneratorConfig(seed=8, events=2000, late_rate=0.0))
    late = generate_events(GeneratorConfig(seed=8, events=2000, late_rate=1.0, late_max_s=7200))
    # Same seed for the base stream → entities/measures line up; only times shift back.
    assert any(la.event_time < ot.event_time for ot, la in zip(on_time, late, strict=True))
    assert all(la.event_time <= ot.event_time for ot, la in zip(on_time, late, strict=True))
