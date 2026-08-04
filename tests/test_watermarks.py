"""Phase 3: watermarks and idle-partition handling, tested at the sink level.

Driving :func:`apply_batch` directly with hand-placed partitions/times lets us
assert the two things that matter about a global watermark: that one silent
partition does not freeze it, and that the partition resuming pulls it back.
``allowed_lateness_s=0`` so ``watermark == max_event_time`` and the arithmetic is
transparent.
"""

from __future__ import annotations

import time
from datetime import datetime, timedelta
from decimal import Decimal

import pytest

from tidal.db import connect
from tidal.generator import SIM_START
from tidal.harness import fresh_settings, truncate_sink
from tidal.models import SinkEvent
from tidal.sink import apply_batch


@pytest.fixture(autouse=True)
def _infra(require_db):
    """Watermark logic lives entirely in Postgres — no Kafka needed."""


def _ev(topic: str, partition: int, offset: int, day_secs: float) -> SinkEvent:
    return SinkEvent(
        source_id=topic,
        partition=partition,
        offset=offset,
        event_id=f"wm-{partition}-{offset}",
        entity_id="e0",
        event_time=SIM_START + timedelta(seconds=day_secs),
        measure=Decimal("1.00"),
    )


def _global_wm(conn, topic: str) -> datetime:
    return conn.execute(
        "SELECT min(watermark) FROM watermarks WHERE topic = %s AND NOT idle", (topic,)
    ).fetchone()[0]


DAY = 86_400


def test_idle_partition_does_not_freeze_the_watermark_then_resumes() -> None:
    settings = fresh_settings(idle_timeout_s=1, allowed_lateness_s=0)
    topic = settings.topic

    with connect(autocommit=True) as conn:
        truncate_sink(conn)

        # Batch A: partition 3 lags a full day behind the others; it governs the min.
        apply_batch(
            conn,
            [
                _ev(topic, 0, 0, 2 * DAY),
                _ev(topic, 1, 0, 2 * DAY),
                _ev(topic, 2, 0, 2 * DAY),
                _ev(topic, 3, 0, 1 * DAY),
            ],
            group="wm",
            settings=settings,
        )
        gwm_governed = _global_wm(conn, topic)
        assert gwm_governed == SIM_START + timedelta(seconds=1 * DAY)

        # Partition 3 goes silent past IDLE_TIMEOUT.
        time.sleep(1.3)

        # Batch B: the live partitions advance to day 3; partition 3 is now excluded
        # from the min, so the global watermark advances instead of freezing.
        apply_batch(
            conn,
            [
                _ev(topic, 0, 1, 3 * DAY),
                _ev(topic, 1, 1, 3 * DAY),
                _ev(topic, 2, 1, 3 * DAY),
            ],
            group="wm",
            settings=settings,
        )
        gwm_idle = _global_wm(conn, topic)
        assert gwm_idle == SIM_START + timedelta(seconds=3 * DAY)
        assert gwm_idle > gwm_governed

        idle = conn.execute(
            "SELECT idle FROM watermarks WHERE topic = %s AND partition = 3", (topic,)
        ).fetchone()[0]
        assert idle is True

        # Batch C: partition 3 resumes (at day 2, still behind) → un-idled → it
        # governs again and the global watermark drops back.
        apply_batch(
            conn, [_ev(topic, 3, 1, 2 * DAY)], group="wm", settings=settings
        )
        gwm_resumed = _global_wm(conn, topic)
        assert gwm_resumed == SIM_START + timedelta(seconds=2 * DAY)
        assert gwm_resumed < gwm_idle
