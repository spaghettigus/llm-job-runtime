"""Command-line interface for llm-job-hammer (`run`, `broken`, `bench`)."""

from __future__ import annotations

import argparse
import os
import platform
import sys
import time
from dataclasses import dataclass
from functools import partial

from llm_job_hammer import db
from llm_job_hammer.broken import (
    BROKEN_VARIANTS,
    BrokenVariantResult,
    run_broken_variants,
    variant_diff,
)
from llm_job_hammer.scenarios import (
    ALL_SCENARIOS,
    ScenarioResult,
    run_all_scenarios,
    run_barrier_threads,
)


def _md_escape(text: str) -> str:
    first_line = text.splitlines()[0].strip() if text else ""
    return (
        first_line.replace("&", "&amp;")
        .replace("<", "&lt;")
        .replace(">", "&gt;")
        .replace("|", r"\|")
    )


def _md_diff(lines: list[str]) -> str:
    parts = []
    for line in lines:
        trimmed = line[1:].strip()
        if not trimmed:
            continue
        body = f"{line[0]} {trimmed}"
        escaped = (
            body.replace("&", "&amp;")
            .replace("<", "&lt;")
            .replace(">", "&gt;")
            .replace("|", r"\|")
            .replace("`", "&#96;")
        )
        parts.append(f"<code>{escaped}</code>")
    return "<br>".join(parts)


def _cmd_run(conninfo: str, runs: int, scenarios: list[str] | None, markdown: bool = False) -> int:
    db.apply_schema(conninfo)
    all_passed = True
    by_name: dict[str, list[ScenarioResult]] = {}

    if not markdown:
        print(f"{'Run':<5} {'Scenario':<18} {'Status':<8} {'Time (ms)':>10}  Detail")
        print("-" * 78)
    for run_idx in range(1, runs + 1):
        for res in run_all_scenarios(conninfo, scenarios):
            by_name.setdefault(res.name, []).append(res)
            status = "PASS" if res.passed else "FAIL"
            if not res.passed:
                all_passed = False
            if not markdown:
                print(
                    f"{run_idx:<5} {res.name:<18} {status:<8} {res.elapsed_ms:>10.1f}  {res.detail}"
                )

    if markdown:
        print(f"### Guards on ({runs} runs)\n")
        print("| Scenario | Passes | Median (ms) | Status |")
        print("|---|---:|---:|---|")
        for name, items in by_name.items():
            passed = sum(1 for r in items if r.passed)
            med = _percentile(sorted(r.elapsed_ms for r in items), 50.0)
            detail = (
                "PASS"
                if passed == len(items)
                else _md_escape(next(r.detail for r in items if not r.passed))
            )
            print(f"| `{name}` | {passed} / {len(items)} | {med:.1f} | {detail} |")
        print()
    return 0 if all_passed else 1


def _cmd_broken(conninfo: str, runs: int, markdown: bool = False) -> int:
    db.apply_schema(conninfo)
    # Confirm unbroken scenarios pass before testing broken variants.
    baseline = run_all_scenarios(
        conninfo,
        ["cap_race", "last_dollar", "late_usage", "late_finisher", "sweep_race"],
    )
    failed_baseline = [r for r in baseline if not r.passed]
    if failed_baseline:
        for r in failed_baseline:
            print(f"BASELINE FAIL {r.name}: {r.detail}", file=sys.stderr)
        return 1

    all_caught = True
    by_variant: dict[str, list[BrokenVariantResult]] = {}
    if not markdown:
        print(
            f"{'Run':<5} {'Variant':<30} {'Scenario':<15} {'Result':<8} {'Time (ms)':>10}  Detail"
        )
        print("-" * 98)
    for run_idx in range(1, runs + 1):
        for res in run_broken_variants(conninfo):
            by_variant.setdefault(res.variant, []).append(res)
            status = "CAUGHT" if res.caught else "MISSED"
            if not res.caught:
                all_caught = False
            if not markdown:
                print(
                    f"{run_idx:<5} {res.variant:<30} {res.scenario:<15} "
                    f"{status:<8} {res.elapsed_ms:>10.1f}  {res.detail}"
                )

    if markdown:
        print(f"### Guards off: broken SQL mutations ({runs} runs)\n")
        print(
            "| Variant | Scenario | Caught | SQL mutation vs `functions.sql` | Observed failure |"
        )
        print("|---|---|---:|---|---|")
        for variant_file, scenario_name, _ in BROKEN_VARIANTS:
            items = by_variant[variant_file]
            caught = sum(1 for r in items if r.caught)
            diff_cell = _md_diff(variant_diff(variant_file))
            obs = _md_escape(items[0].detail)
            print(
                f"| `{variant_file}` | `{scenario_name}` | {caught} / {len(items)} "
                f"| {diff_cell} | {obs} |"
            )
        print()
    return 0 if all_caught else 1


@dataclass(frozen=True)
class BenchRow:
    mode: str
    threads: int
    ops: int
    ops_per_sec: float
    p50_ms: float
    p95_ms: float
    p99_ms: float


def _percentile(sorted_vals: list[float], pct: float) -> float:
    if not sorted_vals:
        return 0.0
    idx = min(len(sorted_vals) - 1, round((pct / 100.0) * (len(sorted_vals) - 1)))
    return sorted_vals[idx]


def _bench_mode(conninfo: str, mode: str, n_threads: int, total_ops: int) -> BenchRow:
    ops_per_thread = max(1, total_ops // n_threads)
    actual_total = ops_per_thread * n_threads

    # Warm up plpgsql compilation on fresh connections before timing.
    db.reset_db(conninfo)
    with db.connect(conninfo) as setup:
        db.create_member(setup, "warm", max_running=100)
        db.grant_credit(setup, "warm", 10_000)
        for _ in range(5):
            db.admit_job(setup, "warm", 1)

    db.reset_db(conninfo)
    max_running = actual_total + 100
    credit = 10_000_000

    with db.connect(conninfo) as setup:
        if mode == "single_member":
            db.create_member(setup, "m0", max_running=max_running)
            db.grant_credit(setup, "m0", credit)
            member_ids = ["m0"] * n_threads
        elif mode == "single_org":
            db.create_org(setup, "org0", max_running=max_running)
            member_ids = [f"m{i}" for i in range(n_threads)]
            for mid in member_ids:
                db.create_member(setup, mid, max_running=max_running, org_id="org0")
                db.grant_credit(setup, mid, credit)
        elif mode == "independent":
            member_ids = [f"m{i}" for i in range(n_threads)]
            for mid in member_ids:
                db.create_member(setup, mid, max_running=max_running)
                db.grant_credit(setup, mid, credit)
        else:
            raise ValueError(f"Unknown bench mode: {mode}")

    conns = [db.connect(conninfo) for _ in range(n_threads)]

    def run_thread(idx: int) -> list[float]:
        conn, mid = conns[idx], member_ids[idx]
        local: list[float] = []
        for _ in range(ops_per_thread):
            t0 = time.perf_counter()
            status, _ = db.admit_job(conn, mid, 1)
            dt_ms = (time.perf_counter() - t0) * 1000.0
            if status != "admitted":
                raise RuntimeError(f"Unexpected admit status in bench: {status}")
            local.append(dt_ms)
        return local

    try:
        wall_t0 = time.perf_counter()
        results, errors = run_barrier_threads(
            [partial(run_thread, i) for i in range(n_threads)], join_timeout_s=60.0
        )
        wall_s = time.perf_counter() - wall_t0
    finally:
        for c in conns:
            c.close()

    if errors:
        raise errors[0]

    all_lat = sorted(v for bucket in results for v in bucket)
    count = len(all_lat)
    return BenchRow(
        mode=mode,
        threads=n_threads,
        ops=count,
        ops_per_sec=count / wall_s if wall_s > 0 else 0.0,
        p50_ms=_percentile(all_lat, 50.0),
        p95_ms=_percentile(all_lat, 95.0),
        p99_ms=_percentile(all_lat, 99.0),
    )


def _cmd_bench(conninfo: str, total_ops: int) -> int:
    db.apply_schema(conninfo)
    cpu_count = os.cpu_count() or 1
    with db.connect(conninfo) as conn:
        pg_ver = str(db.fetch_one(conn, "SHOW server_version")[0])
    print(
        f"Machine: {platform.system()} {platform.release()} ({platform.machine()}), "
        f"{cpu_count} logical CPUs, PostgreSQL {pg_ver}, Python {platform.python_version()}"
    )
    print(f"Workload: {total_ops} total admit_job calls per row (constant table size across modes)")
    print()
    print("| Mode | Threads | Ops | Ops/sec | p50 (ms) | p95 (ms) | p99 (ms) |")
    print("|---|---:|---:|---:|---:|---:|---:|")

    for mode in ("independent", "single_member", "single_org"):
        for n_threads in (1, 4, 8, 16):
            row = _bench_mode(conninfo, mode, n_threads, total_ops)
            print(
                f"| {row.mode} | {row.threads} | {row.ops} | {row.ops_per_sec:.1f} | "
                f"{row.p50_ms:.2f} | {row.p95_ms:.2f} | {row.p99_ms:.2f} |"
            )
    return 0


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="python -m llm_job_hammer",
        description="Concurrency hammer, broken-variant gate, and benchmark for llm-job-runtime.",
    )
    parser.add_argument(
        "--database-url",
        default=None,
        help="PostgreSQL connection string (defaults to DATABASE_URL env var).",
    )
    sub = parser.add_subparsers(dest="command", required=True)

    p_run = sub.add_parser("run", help="Run concurrency hammer scenarios.")
    p_run.add_argument("--runs", type=int, default=1, help="Number of full passes (default: 1).")
    p_run.add_argument(
        "--scenario",
        action="append",
        choices=list(ALL_SCENARIOS),
        default=None,
        help="Optional scenario name(s) to run (default: all 8).",
    )
    p_run.add_argument(
        "--markdown",
        action="store_true",
        help="Print an aggregated GitHub-flavored Markdown summary table.",
    )

    p_broken = sub.add_parser("broken", help="Verify all 6 broken SQL variants are caught.")
    p_broken.add_argument("--runs", type=int, default=1, help="Number of full passes (default: 1).")
    p_broken.add_argument(
        "--markdown",
        action="store_true",
        help="Print a GitHub-flavored Markdown table with live SQL mutation diffs.",
    )

    p_bench = sub.add_parser("bench", help="Benchmark admit_job contention across thread counts.")
    p_bench.add_argument(
        "--total-ops",
        type=int,
        default=800,
        help="Total admit_job calls per row, split evenly across threads (default: 800).",
    )

    return parser


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    conninfo = db.get_database_url(args.database_url)

    if args.command == "run":
        return _cmd_run(conninfo, args.runs, args.scenario, markdown=args.markdown)
    if args.command == "broken":
        return _cmd_broken(conninfo, args.runs, markdown=args.markdown)
    return _cmd_bench(conninfo, args.total_ops)
