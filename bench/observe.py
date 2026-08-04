"""Capture the observability metrics through a scripted incident and render them.

This is the headless stand-in for a live Grafana screenshot: it drives the *real*
sink and the *real* Prometheus instrumentation through the classic watermark
incident, samples ``tidal_watermark_skew_seconds`` and ``tidal_amendments_total``
each tick, and writes an SVG (the same two panels the Grafana dashboard shows).

The scenario, which is the whole point of watermarks:

1. all four partitions advance together — low skew, days close on schedule;
2. partition 3 stalls — skew climbs and, because the global watermark is the
   ``min`` over partitions, window-closing freezes (this is the incident);
3. partition 3 is marked idle (IDLE_TIMEOUT) — it drops out of the ``min``, the
   watermark jumps forward, days close, and the backlog of late events that were
   waiting materialises as a burst of amendments.

Run: ``python bench/observe.py`` (needs ``make up``). Output: observability/observability.svg.
"""

from __future__ import annotations

import time
from datetime import timedelta
from decimal import Decimal
from pathlib import Path

from prometheus_client import REGISTRY

from tidal import metrics
from tidal.db import connect
from tidal.generator import SIM_START
from tidal.harness import fresh_settings, truncate_sink
from tidal.models import SinkEvent
from tidal.sink import apply_batch

HOUR = 3600
OUT = Path(__file__).resolve().parent.parent / "observability" / "observability.svg"


def _ev(topic: str, partition: int, offset: int, hours: float, eid: str) -> SinkEvent:
    return SinkEvent(
        source_id=topic,
        partition=partition,
        offset=offset,
        event_id=eid,
        entity_id=f"e{partition}",
        event_time=SIM_START + timedelta(seconds=hours * HOUR),
        measure=Decimal("1.00"),
    )


def _sample(name: str) -> float:
    v = REGISTRY.get_sample_value(name)
    return float(v) if v is not None else 0.0


def run_scenario() -> tuple[list[float], list[float]]:
    settings = fresh_settings(idle_timeout_s=1, allowed_lateness_s=0)
    topic = settings.topic
    skew_series: list[float] = []
    amend_series: list[float] = []
    off = 0

    with connect(autocommit=True) as conn:
        truncate_sink(conn)
        for tick in range(22):
            batch: list[SinkEvent] = []
            # Partitions 0-2 always advance by 6h/tick.
            for p in (0, 1, 2):
                batch.append(_ev(topic, p, off, tick * 6, f"{topic}-{p}-{off}"))
                off += 1
            # Partition 3: advances with the pack until tick 5, then stalls (flat)
            # through tick 12, is left idle over ticks 13-14, then resumes at tick 15.
            if tick <= 5 or tick >= 15:
                batch.append(_ev(topic, 3, off, tick * 6, f"{topic}-3-{off}"))
                off += 1
            elif tick <= 12:
                batch.append(_ev(topic, 3, off, 5 * 6, f"{topic}-3-{off}"))  # frozen at 30h
                off += 1
            # After the freeze, inject one late event per tick into an early, now-closed
            # day → a burst of amendments once the watermark is unfrozen.
            if tick >= 13:
                batch.append(_ev(topic, 0, off, 2, f"{topic}-late-{off}"))  # ~2h → day 0
                off += 1

            if tick == 13:
                time.sleep(1.2)  # let partition 3 age past IDLE_TIMEOUT

            result = apply_batch(conn, batch, group="obs", settings=settings)
            metrics.record_batch(result, 0.01)
            metrics.refresh_gauges(conn, topic, lag={})
            skew_series.append(_sample("tidal_watermark_skew_seconds") / HOUR)  # in hours
            amend_series.append(_sample("tidal_amendments_total"))

    return skew_series, amend_series


def _panel(x0: int, title: str, series: list[float], color: str, unit: str) -> str:
    w, h = 340, 180
    pad = 34
    lo, hi = 0.0, max(series + [1.0])
    n = len(series)

    def px(i: int) -> float:
        return x0 + pad + (w - 2 * pad) * (i / max(n - 1, 1))

    def py(v: float) -> float:
        return 20 + (h - pad) - (h - pad - 20) * (v - lo) / (hi - lo or 1)

    pts = " ".join(f"{px(i):.1f},{py(v):.1f}" for i, v in enumerate(series))
    axis = (
        f'<line x1="{x0 + pad}" y1="{py(0):.1f}" x2="{x0 + w - pad}" y2="{py(0):.1f}" '
        f'stroke="#888" stroke-width="1"/>'
    )
    label = f'<text x="{x0 + pad}" y="16" font-size="12" fill="#ccc">{title}</text>'
    peak = (
        f'<text x="{x0 + pad}" y="{h + 6}" font-size="10" fill="#999">'
        f"peak {hi:.1f} {unit}</text>"
    )
    line = (
        f'<polyline fill="none" stroke="{color}" stroke-width="2" points="{pts}"/>'
    )
    return f"{label}{axis}{line}{peak}"


def render_svg(skew: list[float], amend: list[float]) -> str:
    body = _panel(0, "watermark skew (hours)", skew, "#e0653a", "h")
    body += _panel(360, "amendments (cumulative)", amend, "#3a8ee0", "")
    return (
        '<svg xmlns="http://www.w3.org/2000/svg" width="720" height="210" '
        'viewBox="0 0 720 210"><rect width="720" height="210" fill="#1b1b1f"/>'
        f"{body}</svg>"
    )


def _spark(series: list[float]) -> str:
    ramp = " .:-=+*#%@"
    hi = max(series) or 1.0
    return "".join(ramp[min(len(ramp) - 1, int(v / hi * (len(ramp) - 1)))] for v in series)


def main() -> None:
    skew, amend = run_scenario()
    OUT.write_text(render_svg(skew, amend), encoding="utf-8")
    print(f"wrote {OUT}")
    print(f"watermark skew (h): {_spark(skew)}  peak={max(skew):.1f}")
    print(f"amendments (cum)  : {_spark(amend)}  final={int(amend[-1])}")


if __name__ == "__main__":
    main()
