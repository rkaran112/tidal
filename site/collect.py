"""Run the real pipeline checks and write their results to site/data/live.json.

Used by the Pages workflow: Redpanda + Postgres are up (docker compose), the schema is
migrated, and this script runs the same commands a developer would — pytest, the
negative control, the chaos harness, a reduced benchmark sweep and the DuckDB mart —
capturing raw output plus the headline numbers the landing page renders.

Each step is independent: a failing or timed-out step is recorded as such and the page
shows it honestly, rather than the whole deploy failing silently.

Run: ``uv run python site/collect.py [--chaos-sessions 20] [--bench-events 20000]``
"""

from __future__ import annotations

import argparse
import json
import os
import platform
import re
import subprocess
import sys
import time
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

ROOT = Path(__file__).resolve().parent.parent
OUT = ROOT / "site" / "data" / "live.json"


def _run(cmd: list[str], timeout: int) -> dict[str, Any]:
    started = time.monotonic()
    try:
        proc = subprocess.run(
            cmd, cwd=ROOT, capture_output=True, text=True, timeout=timeout, check=False
        )
        output, code = proc.stdout + proc.stderr, proc.returncode
    except subprocess.TimeoutExpired as exc:
        out = exc.stdout or ""
        output = (out.decode() if isinstance(out, bytes) else out) + "\n[timed out]"
        code = -1
    lines = [ln for ln in output.splitlines() if "UV_NATIVE_TLS" not in ln]
    return {
        "command": " ".join(cmd),
        "ok": code == 0,
        "seconds": round(time.monotonic() - started, 1),
        "output": "\n".join(lines).strip(),
    }


def pytest_step() -> dict[str, Any]:
    step = _run(["uv", "run", "pytest", "-q", "-p", "no:cacheprovider"], timeout=900)
    m = re.search(r"(\d+) passed", step["output"])
    step["passed"] = int(m.group(1)) if m else 0
    m = re.search(r"(\d+) failed", step["output"])
    step["failed"] = int(m.group(1)) if m else 0
    step["output"] = "\n".join(step["output"].splitlines()[-15:])
    return step


def negative_control_step() -> dict[str, Any]:
    step = _run(["uv", "run", "python", "chaos/runner.py", "--negative-control"], timeout=600)
    rx = r"{} +consumer after replay: sum=([\d.]+) expected=([\d.]+)"
    for name in ("correct", "broken"):
        m = re.search(rx.format(name), step["output"])
        if m:
            step[name] = {"sum": m.group(1), "expected": m.group(2)}
    return step


def chaos_step(sessions: int, seed: int) -> dict[str, Any]:
    step = _run(
        [
            "uv", "run", "python", "chaos/runner.py",
            "--sessions", str(sessions), "--seed", str(seed),
        ],
        timeout=60 * 40,
    )
    step["sessions"] = [
        {"seed": int(m.group(1)), "faults": m.group(2).split(","), "ok": m.group(3) == "ok"}
        for m in re.finditer(r"seed=(\d+) faults=(\S+): (ok|FAIL)", step["output"])
    ]
    m = re.search(r"(\d+)/(\d+) sessions green", step["output"])
    step["green"], step["total"] = (int(m.group(1)), int(m.group(2))) if m else (0, sessions)
    return step


def bench_step(events: int) -> dict[str, Any]:
    step = _run(
        [
            "uv", "run", "python", "bench/run_bench.py",
            "--events", str(events), "--batch-sizes", "100", "500", "--consumers", "1", "4",
        ],
        timeout=60 * 20,
    )
    rows = []
    for m in re.finditer(
        r"^\s*(\d+)\s+(\d+)\s+([\d,]+)\s+([\d.]+)\s+([\d.]+)\s+([\d.]+)\s*$",
        step["output"],
        re.M,
    ):
        rows.append(
            {
                "batch": int(m.group(1)),
                "consumers": int(m.group(2)),
                "eps": int(m.group(3).replace(",", "")),
                "p50": float(m.group(4)),
                "p95": float(m.group(5)),
                "p99": float(m.group(6)),
            }
        )
    step["rows"] = rows
    step["events"] = events
    return step


def mart_step() -> dict[str, Any]:
    step = _run(["uv", "run", "python", "-m", "tidal.mart"], timeout=600)
    step["output"] = "\n".join(step["output"].splitlines()[-25:])
    return step


def main() -> int:
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--chaos-sessions", type=int, default=20)
    p.add_argument("--bench-events", type=int, default=20_000)
    a = p.parse_args()

    run_id = os.environ.get("GITHUB_RUN_ID")
    repo = os.environ.get("GITHUB_REPOSITORY")
    server = os.environ.get("GITHUB_SERVER_URL", "https://github.com")
    seed = int(run_id) % 1_000_000 if run_id else int(time.time()) % 1_000_000

    steps: dict[str, Any] = {}
    for name, fn in (
        ("pytest", pytest_step),
        ("negative_control", negative_control_step),
        ("chaos", lambda: chaos_step(a.chaos_sessions, seed)),
        ("bench", lambda: bench_step(a.bench_events)),
        ("mart", mart_step),
    ):
        print(f"== {name}", flush=True)
        steps[name] = fn()
        print(steps[name]["output"][-2000:], flush=True)

    sha = os.environ.get("GITHUB_SHA") or subprocess.run(
        ["git", "rev-parse", "HEAD"], cwd=ROOT, capture_output=True, text=True, check=False
    ).stdout.strip()
    data = {
        "generated_at": datetime.now(UTC).isoformat(timespec="seconds"),
        "commit": sha,
        "repo_url": f"{server}/{repo}" if repo else None,
        "run_url": f"{server}/{repo}/actions/runs/{run_id}" if repo and run_id else None,
        "runner": f"{platform.system()} {platform.machine()}, {os.cpu_count()} CPUs",
        "chaos_seed": seed,
        "steps": steps,
    }
    OUT.parent.mkdir(parents=True, exist_ok=True)
    OUT.write_text(json.dumps(data, indent=2))
    print(f"wrote {OUT.relative_to(ROOT)}")
    # Never fail the deploy here: the page reports failures itself.
    return 0


if __name__ == "__main__":
    sys.exit(main())
