"""Phase 0 done-check as a test: one message round-trips through Redpanda.

Skipped unless Redpanda is reachable (see conftest `require_kafka`).
"""

from __future__ import annotations

from tidal.smoke import run_smoke


def test_smoke_round_trip(require_kafka) -> None:
    assert run_smoke() is True
