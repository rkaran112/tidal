"""Duplicate-and-reorder fault harness (SPEC.md Phase 6).

Each session produces an aggressively duplicated/reordered/late workload to a
fresh topic, then tortures the consumer — SIGKILL mid-batch, ``docker pause`` the
database and the broker, concurrent consumers on the same partitions, and manual
offset-rewind replays — heals, drains to the end of the log, and asserts the six
invariants from SPEC.md section 6 against ground truth, exactly.

The consumer assigns partitions manually (offsets live in the sink), so there is
no Kafka consumer-group rebalance to trigger. The equivalent hazard —
partition-assignment / double-processing bugs — is exercised by running two
consumers on the same partitions at once and by hand-rewinding committed offsets;
both must be absorbed by the idempotent, transactional sink.

The negative control (``--negative-control``) is deterministic: replay a
committed offset range through the *correct* consumer and through the ``broken``
one (offsets written outside the data transaction, non-idempotent aggregates).
The correct sink stays exact; the broken one double-counts. That single contrast
is the most persuasive artifact in the repo — see RESULTS.md.

Run: ``python chaos/runner.py --sessions 200``  /  ``--negative-control``.
"""

from __future__ import annotations

import argparse
import os
import random
import subprocess
import sys
import time
from dataclasses import dataclass
from decimal import Decimal
from pathlib import Path

from tidal.config import Settings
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

REPO_ROOT = Path(__file__).resolve().parent.parent
SCRATCH = REPO_ROOT / "chaos" / "_work"
DB_CONTAINER = "tidal-db"
BROKER_CONTAINER = "tidal-redpanda"

FAULTS = ("kill", "pause_db", "pause_broker", "concurrent", "replay")


@dataclass
class SessionResult:
    seed: int
    ok: bool
    faults: list[str]
    failures: list[str]


def _consumer_env(settings: Settings, group: str) -> dict[str, str]:
    env = os.environ.copy()
    env.update(
        {
            "TIDAL_TOPIC": settings.topic,
            "TIDAL_CONSUMER_GROUP": group,
            "TIDAL_PARTITIONS": str(settings.partitions),
            "TIDAL_BATCH_SIZE": str(settings.batch_size),
            "TIDAL_ALLOWED_LATENESS_S": str(settings.allowed_lateness_s),
            "TIDAL_AMENDMENT_WINDOW_DAYS": str(settings.amendment_window_days),
        }
    )
    return env


def _spawn_consumer(
    settings: Settings, group: str, *, broken: bool = False
) -> subprocess.Popen[bytes]:
    args = [sys.executable, "-m", "tidal.consumer", "--group", group]
    if broken:
        args.append("--broken")
    return subprocess.Popen(
        args,
        env=_consumer_env(settings, group),
        cwd=str(REPO_ROOT),
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
    )


def _docker(*cmd: str) -> None:
    subprocess.run(["docker", *cmd], check=False, capture_output=True)


def _produce_workload(settings: Settings, seed: int, gt_path: Path) -> None:
    """Aggressive duplicates/reorder/late, but late < amendment window so nothing
    quarantines and the exact-equality assertions have a fixed answer."""
    cfg = GeneratorConfig(
        seed=seed,
        events=random.choice([3000, 5000, 8000]),
        entities=25,
        days=5,
        duplicate_rate=0.4,
        late_rate=0.05,
        late_max_s=2 * 86_400,
        reorder_window=64,
    )
    events = generate_events(cfg)
    write_ground_truth(events, gt_path)
    produce(build_wire_stream(events, cfg), settings, cfg)


def _final_drain(settings: Settings, group: str) -> None:
    """Heal and catch up to the log end, retrying past transient DB/broker hiccups."""
    for attempt in range(6):
        try:
            run(settings, group=group, drain=True, idle_polls=8)
            return
        except Exception:  # noqa: BLE001 — chaos: any transient failure, retry
            time.sleep(0.5 * (attempt + 1))
    run(settings, group=group, drain=True, idle_polls=8)


def _rewind_offsets(settings: Settings, group: str, by: int) -> None:
    """Pretend an offset commit was lost: rewind stored offsets so the next run
    replays a range. The idempotent sink must make the replay a no-op."""
    with connect(autocommit=True) as conn:
        conn.execute(
            'UPDATE consumer_offsets SET "offset" = GREATEST("offset" - %s, -1) '
            "WHERE consumer_group = %s AND topic = %s",
            (by, group, settings.topic),
        )


def run_session(seed: int) -> SessionResult:
    SCRATCH.mkdir(parents=True, exist_ok=True)
    rng = random.Random(seed)
    settings = fresh_settings(batch_size=rng.choice([100, 300, 700]))
    group = f"chaos-{seed}"
    gt_path = SCRATCH / f"gt-{seed}.jsonl"

    with connect(autocommit=True) as conn:
        truncate_sink(conn)
    _produce_workload(settings, seed, gt_path)

    chosen = rng.sample(FAULTS, k=rng.randint(2, len(FAULTS)))
    for fault in chosen:
        if fault == "kill":
            for _ in range(rng.randint(1, 3)):
                proc = _spawn_consumer(settings, group)
                time.sleep(rng.uniform(0.2, 1.0))
                proc.kill()
                proc.wait(timeout=10)
        elif fault == "pause_db":
            proc = _spawn_consumer(settings, group)
            time.sleep(0.3)
            _docker("pause", DB_CONTAINER)
            time.sleep(rng.uniform(0.3, 0.8))
            _docker("unpause", DB_CONTAINER)
            time.sleep(0.2)
            proc.kill()
            proc.wait(timeout=10)
        elif fault == "pause_broker":
            proc = _spawn_consumer(settings, group)
            time.sleep(0.3)
            _docker("pause", BROKER_CONTAINER)
            time.sleep(rng.uniform(0.3, 0.8))
            _docker("unpause", BROKER_CONTAINER)
            time.sleep(0.2)
            proc.kill()
            proc.wait(timeout=10)
        elif fault == "concurrent":
            # Two consumers, same partitions, at once — stands in for a rebalance /
            # double-assignment. Idempotency must absorb the overlap.
            p1 = _spawn_consumer(settings, group)
            p2 = _spawn_consumer(settings, group)
            time.sleep(rng.uniform(0.5, 1.2))
            p1.kill()
            p2.kill()
            p1.wait(timeout=10)
            p2.wait(timeout=10)
        elif fault == "replay":
            _final_drain(settings, group)  # get some offsets committed first
            _rewind_offsets(settings, group, by=rng.randint(50, 500))

    _final_drain(settings, group)

    ends = end_offsets(settings)
    with connect(autocommit=True) as conn:
        report = verify_sink(
            conn, load_ground_truth(gt_path), topic=settings.topic, end_offsets=ends, group=group
        )
    gt_path.unlink(missing_ok=True)
    return SessionResult(seed=seed, ok=report.ok, faults=chosen, failures=report.failures)


def run_negative_control(seed: int = 777) -> bool:
    """Deterministically show the broken consumer double-counts under replay while
    the correct one does not. Returns True iff the control behaved as expected
    (broken FAILS, correct PASSES)."""
    SCRATCH.mkdir(parents=True, exist_ok=True)
    gt_path = SCRATCH / "gt-negctl.jsonl"

    def one(broken: bool) -> tuple[Decimal, Decimal]:
        settings = fresh_settings(batch_size=200)
        group = "negctl"
        with connect(autocommit=True) as conn:
            truncate_sink(conn)
        _produce_workload(settings, seed, gt_path)
        # Full drain, then rewind offsets and drain again — a replay of a committed
        # range. Correct: no-op. Broken: re-applies non-idempotent deltas.
        run(settings, group=group, drain=True, broken=broken)
        _rewind_offsets(settings, group, by=100_000)  # rewind everything
        run(settings, group=group, drain=True, broken=broken)
        gt = load_ground_truth(gt_path)
        exp = sum((e.measure for e in gt), Decimal(0))
        with connect(autocommit=True) as conn:
            row = conn.execute("SELECT coalesce(sum(sum_measure),0) FROM daily_agg").fetchone()
        assert row is not None
        return exp, row[0]

    exp_c, got_c = one(broken=False)
    exp_b, got_b = one(broken=True)
    gt_path.unlink(missing_ok=True)

    correct_ok = got_c == exp_c
    broken_failed = got_b != exp_b
    print(
        f"  correct  consumer after replay: sum={got_c} expected={exp_c} -> "
        f"{'exact [PASS]' if correct_ok else 'MISMATCH [BAD]'}"
    )
    print(
        f"  broken   consumer after replay: sum={got_b} expected={exp_b} -> "
        f"{'double-counted [as expected]' if broken_failed else 'no failure [BAD]'}"
    )
    return correct_ok and broken_failed


def main(argv: list[str] | None = None) -> int:
    p = argparse.ArgumentParser(description="tidal chaos fault harness")
    p.add_argument("--sessions", type=int, default=int(os.environ.get("SESSIONS", "20")))
    p.add_argument("--seed", type=int, default=None)
    p.add_argument("--negative-control", action="store_true")
    a = p.parse_args(argv)

    if a.negative_control:
        print("negative control (broken vs correct under replay):")
        ok = run_negative_control()
        print("NEGATIVE CONTROL:", "as expected" if ok else "DID NOT REPRODUCE")
        return 0 if ok else 1

    base = a.seed if a.seed is not None else random.randrange(1_000_000)
    passed = 0
    for i in range(a.sessions):
        res = run_session(base + i)
        status = "ok" if res.ok else "FAIL"
        print(
            f"session {i + 1}/{a.sessions} seed={res.seed} "
            f"faults={','.join(res.faults)}: {status}"
        )
        if res.ok:
            passed += 1
        else:
            for f in res.failures:
                print(f"    {f}")
    print(f"\n{passed}/{a.sessions} sessions green")
    return 0 if passed == a.sessions else 1


if __name__ == "__main__":
    raise SystemExit(main())
