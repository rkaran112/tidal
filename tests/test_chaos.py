"""The negative control as a test: the whole design exists to prevent this.

Deterministic and Docker-free (it drives the consumer in-process), so it runs in
CI. The full kill/pause/replay session sweep is ``make chaos SESSIONS=200``.
"""

from __future__ import annotations

from chaos.runner import run_negative_control


def test_broken_sink_double_counts_under_replay(require_kafka, require_db) -> None:
    # Correct sink stays exact after a full offset-rewind replay; the broken one
    # (offsets outside the data txn, non-idempotent deltas) double-counts.
    assert run_negative_control(seed=555) is True
