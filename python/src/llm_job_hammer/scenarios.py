"""Eight concurrency and fault-injection hammer scenarios for llm-job-runtime."""

from __future__ import annotations

import contextlib
import json
import os
import signal
import subprocess
import tempfile
import threading
import time
from collections import Counter
from collections.abc import Callable
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from functools import partial
from pathlib import Path
from typing import Any

from llm_job_hammer import db
from llm_job_hammer.provider import ErrorResponse, LocalProvider, ProviderRequest, StreamResponse


@dataclass(frozen=True)
class ScenarioResult:
    name: str
    passed: bool
    elapsed_ms: float
    detail: str


ScenarioFn = Callable[[str], ScenarioResult]


def _run_timed(name: str, fn: Callable[[], str | None]) -> ScenarioResult:
    t0 = time.perf_counter()
    try:
        failure = fn()
    except Exception as exc:
        elapsed = (time.perf_counter() - t0) * 1000.0
        return ScenarioResult(
            name=name,
            passed=False,
            elapsed_ms=elapsed,
            detail=f"unexpected exception: {type(exc).__name__}: {exc}",
        )
    elapsed = (time.perf_counter() - t0) * 1000.0
    if failure is not None:
        return ScenarioResult(name=name, passed=False, elapsed_ms=elapsed, detail=failure)
    return ScenarioResult(name=name, passed=True, elapsed_ms=elapsed, detail="ok")


def _format_violations(violations: list[tuple[str, str]]) -> str:
    sample = "; ".join(f"{inv}({det})" for inv, det in violations[:5])
    extra = f" (+{len(violations) - 5} more)" if len(violations) > 5 else ""
    return f"invariant violations: {sample}{extra}"


def _run_barrier_threads(
    tasks: list[Callable[[], Any]],
) -> tuple[list[Any], list[Exception]]:
    barrier = threading.Barrier(len(tasks))
    results: list[Any] = [None] * len(tasks)
    errors: list[Exception] = []
    err_lock = threading.Lock()

    def worker(idx: int, task: Callable[[], Any]) -> None:
        try:
            barrier.wait(timeout=10.0)
            results[idx] = task()
        except Exception as exc:
            with err_lock:
                errors.append(exc)

    threads = [
        threading.Thread(target=worker, args=(idx, task), daemon=True)
        for idx, task in enumerate(tasks)
    ]
    for t in threads:
        t.start()
    for idx, t in enumerate(threads):
        t.join(timeout=15.0)
        if t.is_alive():
            with err_lock:
                errors.append(TimeoutError(f"barrier thread {idx} hung beyond 15s"))
    return results, errors


def scenario_cap_race(conninfo: str) -> ScenarioResult:
    """Race parallel admissions against solo-member and org concurrency caps."""

    def _body() -> str | None:
        rounds = 5
        solo_cap = 3
        org_cap = 4
        n_threads = 16
        conns = [db.connect(conninfo) for _ in range(n_threads)]
        try:
            for r in range(rounds):
                # Part A: Solo member (no org)
                db.reset_db(conninfo)
                with db.connect(conninfo) as setup:
                    db.create_member(setup, "solo", max_running=solo_cap, org_id=None)
                    db.grant_credit(setup, "solo", 10_000)

                results, errors = _run_barrier_threads(
                    [partial(db.admit_job, c, "solo", 100) for c in conns]
                )
                if errors:
                    return f"solo round {r}: SQL error: {type(errors[0]).__name__}: {errors[0]}"

                admitted = sum(1 for status, _ in results if status == "admitted")
                with db.connect(conninfo) as check:
                    row = check.execute(
                        "SELECT COUNT(*) FROM job WHERE member_id = 'solo' "
                        "AND state IN ('queued', 'running')"
                    ).fetchone()
                    assert row is not None
                    active = int(row[0])

                if admitted != solo_cap or active != solo_cap:
                    return (
                        f"solo round {r}: expected admitted={solo_cap} active={solo_cap}, "
                        f"got admitted={admitted} active={active}"
                    )
                violations = db.check_invariants(conninfo)
                if violations:
                    return f"solo round {r}: {_format_violations(violations)}"

                # Part B: Org cap across 8 members (2 threads per member)
                db.reset_db(conninfo)
                with db.connect(conninfo) as setup:
                    db.create_org(setup, "org1", max_running=org_cap)
                    for m_idx in range(8):
                        mid = f"m{m_idx}"
                        db.create_member(setup, mid, max_running=5, org_id="org1")
                        db.grant_credit(setup, mid, 10_000)

                org_tasks: list[Callable[[], Any]] = [
                    partial(db.admit_job, conns[i], f"m{i // 2}", 100) for i in range(n_threads)
                ]
                results, errors = _run_barrier_threads(org_tasks)
                if errors:
                    return f"org round {r}: SQL error: {type(errors[0]).__name__}: {errors[0]}"

                admitted = sum(1 for status, _ in results if status == "admitted")
                with db.connect(conninfo) as check:
                    row = check.execute(
                        "SELECT COUNT(*) FROM job WHERE org_id = 'org1' "
                        "AND state IN ('queued', 'running')"
                    ).fetchone()
                    assert row is not None
                    active = int(row[0])

                if admitted != org_cap or active != org_cap:
                    return (
                        f"org round {r}: expected admitted={org_cap} active={org_cap}, "
                        f"got admitted={admitted} active={active}"
                    )
                violations = db.check_invariants(conninfo)
                if violations:
                    return f"org round {r}: {_format_violations(violations)}"
        finally:
            for c in conns:
                c.close()
        return None

    return _run_timed("cap_race", _body)


def scenario_last_dollar(conninfo: str) -> ScenarioResult:
    """Race finishing jobs and new admissions against a tight wallet."""

    def _body() -> str | None:
        rounds = 15
        n_finish = 4
        n_admit = 4
        conns = [db.connect(conninfo) for _ in range(n_finish + n_admit)]
        try:
            for r in range(rounds):
                db.reset_db(conninfo)
                job_ids: list[int] = []
                with db.connect(conninfo) as setup:
                    db.create_member(setup, "m1", max_running=10)
                    db.grant_credit(setup, "m1", 100)
                    for i in range(n_finish):
                        status, jid = db.admit_job(setup, "m1", hold_micro=20, max_attempts=2)
                        if status != "admitted" or jid is None:
                            return f"round {r}: setup admit failed: {status}"
                        claimed = db.claim_job(setup, timedelta(seconds=30))
                        if claimed is None:
                            return f"round {r}: setup claim returned None"
                        db.record_usage(setup, claimed.job_id, claimed.attempt, f"r{r}-c{i}", 50)
                        job_ids.append(claimed.job_id)

                tasks: list[Callable[[], Any]] = [
                    partial(db.finish_job, conns[i], jid, 1, True, result={"ok": True})
                    for i, jid in enumerate(job_ids)
                ]
                for i in range(n_admit):
                    tasks.append(partial(db.admit_job, conns[n_finish + i], "m1", 20))

                results, errors = _run_barrier_threads(tasks)
                if errors:
                    return f"round {r}: SQL error: {type(errors[0]).__name__}: {errors[0]}"

                for i in range(n_finish):
                    fin_status, _, _ = results[i]
                    if fin_status != "ok":
                        return f"round {r}: finish_job[{i}] expected 'ok', got {fin_status!r}"
                for i in range(n_admit):
                    adm_status, _ = results[n_finish + i]
                    if adm_status not in ("admitted", "insufficient_balance"):
                        return f"round {r}: unexpected admit status {adm_status!r}"

                violations = db.check_invariants(conninfo)
                if violations:
                    return f"round {r}: {_format_violations(violations)}"
        finally:
            for c in conns:
                c.close()
        return None

    return _run_timed("last_dollar", _body)


def scenario_late_usage(conninfo: str) -> ScenarioResult:
    """Race finish_job against concurrent record_usage calls on the same job."""

    def _body() -> str | None:
        rounds = 15
        n_usage = 8
        conns = [db.connect(conninfo) for _ in range(n_usage + 1)]
        try:
            for r in range(rounds):
                db.reset_db(conninfo)
                with db.connect(conninfo) as setup:
                    db.create_member(setup, "m1", max_running=5)
                    db.grant_credit(setup, "m1", 5_000)
                    status, jid = db.admit_job(setup, "m1", hold_micro=500)
                    if status != "admitted" or jid is None:
                        return f"round {r}: setup admit failed: {status}"
                    claimed = db.claim_job(setup, timedelta(seconds=30))
                    if claimed is None:
                        return f"round {r}: setup claim returned None"

                tasks: list[Callable[[], Any]] = [
                    partial(db.finish_job, conns[0], claimed.job_id, 1, True, result={"done": True})
                ]
                for i in range(n_usage):
                    tasks.append(
                        partial(
                            db.record_usage, conns[i + 1], claimed.job_id, 1, f"r{r}-call-{i}", 40
                        )
                    )

                results, errors = _run_barrier_threads(tasks)
                if errors:
                    return f"round {r}: SQL error: {type(errors[0]).__name__}: {errors[0]}"

                fin_status, _, _ = results[0]
                if fin_status != "ok":
                    return f"round {r}: finish_job expected 'ok', got {fin_status!r}"
                for i in range(n_usage):
                    u_status = results[i + 1]
                    if u_status != "recorded":
                        return f"round {r}: record_usage[{i}] expected 'recorded', got {u_status!r}"

                with db.connect(conninfo) as check:
                    unsettled = check.execute(
                        "SELECT COUNT(*) FROM usage WHERE job_id = %s AND charged_micro IS NULL",
                        (claimed.job_id,),
                    ).fetchone()
                    assert unsettled is not None
                    if int(unsettled[0]) != 0:
                        return f"round {r}: {unsettled[0]} usage rows left with charged_micro NULL"

                    usage_sum_row = check.execute(
                        "SELECT COALESCE(SUM(charged_micro), 0) FROM usage WHERE job_id = %s",
                        (claimed.job_id,),
                    ).fetchone()
                    ledger_row = check.execute(
                        "SELECT COALESCE(-SUM(amount_micro), 0) FROM ledger_entry "
                        "WHERE job_id = %s AND kind = 'charge'",
                        (claimed.job_id,),
                    ).fetchone()
                    assert usage_sum_row is not None and ledger_row is not None
                    if int(usage_sum_row[0]) != int(ledger_row[0]):
                        return (
                            f"round {r}: usage charged {usage_sum_row[0]} "
                            f"!= ledger charge {ledger_row[0]}"
                        )

                violations = db.check_invariants(conninfo)
                if violations:
                    return f"round {r}: {_format_violations(violations)}"
        finally:
            for c in conns:
                c.close()
        return None

    return _run_timed("late_usage", _body)


def scenario_worker_killed(conninfo: str) -> ScenarioResult:
    """SIGKILL a real Node worker mid-stream and verify another worker finishes and charges once."""

    def _body() -> str | None:
        db.reset_db(conninfo)
        worker_cli = db.locate_worker_cli()
        with db.connect(conninfo) as setup:
            db.create_member(setup, "m1", max_running=2)
            db.grant_credit(setup, "m1", 2_000)
            status, job_id = db.admit_job(setup, "m1", hold_micro=500, max_attempts=2)
            if status != "admitted" or job_id is None:
                return f"setup admit failed: {status}"

        first_chunk_sent = threading.Event()
        release_hold = threading.Event()
        seen_attempts: list[int] = []

        def handler(req: ProviderRequest, seq: int) -> StreamResponse:
            seen_attempts.append(req.attempt)
            if seq == 1:
                return StreamResponse(
                    chunks=("partial-", "never-sent"),
                    input_tokens=10,
                    output_tokens=10,
                    cost_micro=400,
                    on_first_chunk=first_chunk_sent,
                    hold_after_first_chunk=release_hold,
                    hold_timeout_s=5.0,
                )
            return StreamResponse(
                chunks=("complete-", "reply"),
                input_tokens=12,
                output_tokens=8,
                cost_micro=400,
            )

        worker_env = {**os.environ, "DATABASE_URL": conninfo}
        w1: subprocess.Popen[bytes] | None = None
        w2: subprocess.Popen[str] | None = None
        with LocalProvider(handler) as provider:
            try:
                w1 = subprocess.Popen(
                    [
                        "node",
                        str(worker_cli),
                        "--provider-url",
                        provider.url,
                        "--lease-ms",
                        "300",
                        "--poll-ms",
                        "20",
                    ],
                    stdout=subprocess.DEVNULL,
                    stderr=subprocess.DEVNULL,
                    env=worker_env,
                )
                if not first_chunk_sent.wait(timeout=10.0):
                    return "worker 1 did not receive first SSE chunk within 10s"

                # Deterministic SIGKILL mid-stream!
                w1.kill()
                w1_rc = w1.wait(timeout=5.0)
                w1 = None
                release_hold.set()
                if w1_rc != -signal.SIGKILL:
                    return f"expected worker 1 to die by SIGKILL, got exit code {w1_rc}"

                # Wait past the 300ms lease expiry so worker 2 can reclaim attempt 2.
                time.sleep(0.45)

                w2 = subprocess.Popen(
                    [
                        "node",
                        str(worker_cli),
                        "--provider-url",
                        provider.url,
                        "--lease-ms",
                        "300",
                        "--poll-ms",
                        "20",
                        "--exit-when-idle",
                    ],
                    stdout=subprocess.PIPE,
                    stderr=subprocess.PIPE,
                    text=True,
                    env=worker_env,
                )
                _, w2_err = w2.communicate(timeout=15.0)
                if w2.returncode != 0:
                    return f"worker 2 exited with code {w2.returncode}: {w2_err.strip()}"
                w2 = None
            finally:
                release_hold.set()
                for proc in (w1, w2):
                    if proc is not None and proc.poll() is None:
                        proc.kill()
                        with contextlib.suppress(subprocess.TimeoutExpired):
                            proc.wait(timeout=5.0)

        if 2 not in seen_attempts:
            return f"provider never saw attempt 2; seen attempts: {seen_attempts}"

        with db.connect(conninfo) as check:
            job_row = check.execute(
                "SELECT state, attempt FROM job WHERE id = %s", (job_id,)
            ).fetchone()
            if job_row is None:
                return "job row missing"
            state, attempt = str(job_row[0]), int(job_row[1])
            if state != "succeeded" or attempt != 2:
                return f"expected job (succeeded, attempt=2), got ({state}, attempt={attempt})"

            wallet_row = check.execute(
                "SELECT balance_micro, held_micro FROM wallet WHERE member_id = 'm1'"
            ).fetchone()
            assert wallet_row is not None
            balance, held = int(wallet_row[0]), int(wallet_row[1])
            if balance != 1_600 or held != 0:
                return (
                    f"expected wallet (balance=1600, held=0), got (balance={balance}, held={held})"
                )

            charges = check.execute(
                "SELECT amount_micro FROM ledger_entry WHERE job_id = %s AND kind = 'charge'",
                (job_id,),
            ).fetchall()
            if len(charges) != 1 or int(charges[0][0]) != -400:
                return f"expected single charge of -400, got {charges}"

        violations = db.check_invariants(conninfo)
        if violations:
            return _format_violations(violations)
        return None

    return _run_timed("worker_killed", _body)


def scenario_late_finisher(conninfo: str) -> ScenarioResult:
    """Verify a stale attempt finishing after reclaim returns stale and does not overwrite."""

    def _body() -> str | None:
        rounds = 5
        with db.connect(conninfo) as conn:
            for r in range(rounds):
                db.reset_db(conninfo)
                db.create_member(conn, "m1", max_running=2)
                db.grant_credit(conn, "m1", 2_000)
                status, jid = db.admit_job(conn, "m1", hold_micro=500, max_attempts=2)
                if status != "admitted" or jid is None:
                    return f"round {r}: setup admit failed: {status}"

                t0 = datetime(2026, 1, 1, 12, 0, 0, tzinfo=UTC)
                t1 = t0 + timedelta(seconds=10)

                c1 = db.claim_job(conn, timedelta(seconds=5), now=t0)
                if c1 is None or c1.attempt != 1:
                    return f"round {r}: failed to claim attempt 1"
                db.record_usage(conn, jid, 1, f"r{r}-a1-c1", 250)

                c2 = db.claim_job(conn, timedelta(seconds=5), now=t1)
                if c2 is None or c2.attempt != 2:
                    return f"round {r}: failed to claim attempt 2"
                db.record_usage(conn, jid, 2, f"r{r}-a2-c1", 120)

                late_status, _, _ = db.finish_job(
                    conn, jid, 1, True, result="from-attempt-1", now=t1
                )
                if late_status != "stale":
                    return f"round {r}: late finisher expected 'stale', got '{late_status}'"

                mid_row = conn.execute(
                    "SELECT state, attempt FROM job WHERE id = %s", (jid,)
                ).fetchone()
                assert mid_row is not None
                if str(mid_row[0]) != "running" or int(mid_row[1]) != 2:
                    return f"round {r}: job should still be running on attempt 2, got {mid_row}"

                win_status, charged, absorbed = db.finish_job(
                    conn, jid, 2, True, result="from-attempt-2", now=t1
                )
                if win_status != "ok" or charged != 120 or absorbed != 250:
                    return (
                        f"round {r}: winning finish expected ('ok', 120, 250), "
                        f"got ({win_status!r}, {charged}, {absorbed})"
                    )

                final_row = conn.execute(
                    "SELECT state, attempt, result FROM job WHERE id = %s", (jid,)
                ).fetchone()
                assert final_row is not None
                if (
                    str(final_row[0]) != "succeeded"
                    or int(final_row[1]) != 2
                    or final_row[2] != "from-attempt-2"
                ):
                    return f"round {r}: unexpected final job row: {final_row}"

                violations = db.check_invariants(conninfo)
                if violations:
                    return f"round {r}: {_format_violations(violations)}"
        return None

    return _run_timed("late_finisher", _body)


def scenario_sweep_race(conninfo: str) -> ScenarioResult:
    """Race sweep_job against finish_job on an expired out-of-attempts job."""

    def _body() -> str | None:
        rounds = 15
        conns = [db.connect(conninfo) for _ in range(4)]
        try:
            for r in range(rounds):
                db.reset_db(conninfo)
                with db.connect(conninfo) as setup:
                    db.create_member(setup, "m1", max_running=5)
                    db.grant_credit(setup, "m1", 2_000)
                    # Extra active job keeps held_micro >= 500 so a double-release corrupts held.
                    s_extra, _ = db.admit_job(setup, "m1", hold_micro=500, max_attempts=2)
                    if s_extra != "admitted":
                        return f"round {r}: extra admit failed: {s_extra}"

                    s_target, target_id = db.admit_job(setup, "m1", hold_micro=200, max_attempts=1)
                    if s_target != "admitted" or target_id is None:
                        return f"round {r}: target admit failed: {s_target}"

                    # Claim the extra job? No, claim orders by created_at, id.
                    # Claim extra first, then target so target is claimed with expired lease!
                    t_past = datetime.now(UTC) - timedelta(seconds=10)
                    # Keep extra job alive with a long lease so sweep never touches it.
                    c_extra = db.claim_job(setup, timedelta(hours=1), now=t_past)
                    c_target = db.claim_job(setup, timedelta(milliseconds=1), now=t_past)
                    if c_extra is None or c_target is None or c_target.job_id != target_id:
                        return f"round {r}: unexpected claim order: {c_extra}, {c_target}"

                    db.record_usage(setup, target_id, 1, f"r{r}-call", 100)

                tasks: list[Callable[[], Any]] = [
                    partial(db.sweep_job, conns[0]),
                    partial(db.sweep_job, conns[1]),
                    partial(db.finish_job, conns[2], target_id, 1, True, result={"won": True}),
                    partial(db.sweep_job, conns[3]),
                ]
                results, errors = _run_barrier_threads(tasks)
                if errors:
                    return f"round {r}: SQL error: {type(errors[0]).__name__}: {errors[0]}"

                swept_ids = [res for res in (results[0], results[1], results[3]) if res is not None]
                fin_status, _, _ = results[2]

                with db.connect(conninfo) as check:
                    job_row = check.execute(
                        "SELECT state FROM job WHERE id = %s", (target_id,)
                    ).fetchone()
                    wallet_row = check.execute(
                        "SELECT balance_micro, held_micro FROM wallet WHERE member_id = 'm1'"
                    ).fetchone()
                    assert job_row is not None and wallet_row is not None
                    state = str(job_row[0])
                    balance, held = int(wallet_row[0]), int(wallet_row[1])
                    if held != 500:
                        return f"round {r}: expected held_micro=500, got {held}"
                    if fin_status == "ok":
                        if swept_ids or state != "succeeded" or balance != 1_900:
                            return (
                                f"round {r}: status mismatch: finish='ok' but "
                                f"swept={swept_ids} state={state} balance={balance}"
                            )
                    elif fin_status == "stale":
                        if swept_ids != [target_id] or state != "failed" or balance != 2_000:
                            return (
                                f"round {r}: status mismatch: finish='stale' but "
                                f"swept={swept_ids} state={state} balance={balance}"
                            )
                    else:
                        return f"round {r}: unexpected finish status {fin_status!r}"

                violations = db.check_invariants(conninfo)
                if violations:
                    return f"round {r}: {_format_violations(violations)}"
        finally:
            for c in conns:
                c.close()
        return None

    return _run_timed("sweep_race", _body)


def scenario_double_delivery(conninfo: str) -> ScenarioResult:
    """Send identical record_usage and finish_job calls from 6 concurrent connections."""

    def _body() -> str | None:
        rounds = 5
        n_threads = 6
        conns = [db.connect(conninfo) for _ in range(n_threads)]
        try:
            for r in range(rounds):
                db.reset_db(conninfo)
                with db.connect(conninfo) as setup:
                    db.create_member(setup, "m1", max_running=2)
                    db.grant_credit(setup, "m1", 2_000)
                    status, jid = db.admit_job(setup, "m1", hold_micro=500)
                    if status != "admitted" or jid is None:
                        return f"round {r}: setup admit failed: {status}"
                    claimed = db.claim_job(setup, timedelta(seconds=30))
                    if claimed is None:
                        return f"round {r}: setup claim returned None"

                call_id = f"r{r}-dup-call"
                usage_results, usage_errors = _run_barrier_threads(
                    [
                        partial(db.record_usage, conns[i], claimed.job_id, 1, call_id, 250)
                        for i in range(n_threads)
                    ]
                )
                if usage_errors:
                    return (
                        f"round {r}: record_usage error: "
                        f"{type(usage_errors[0]).__name__}: {usage_errors[0]}"
                    )
                usage_counts = Counter(usage_results)
                if usage_counts["recorded"] != 1 or usage_counts["duplicate"] != n_threads - 1:
                    return f"round {r}: unexpected record_usage counts: {dict(usage_counts)}"

                finish_results, finish_errors = _run_barrier_threads(
                    [
                        partial(db.finish_job, conns[i], claimed.job_id, 1, True, result={"r": r})
                        for i in range(n_threads)
                    ]
                )
                if finish_errors:
                    return (
                        f"round {r}: finish_job error: "
                        f"{type(finish_errors[0]).__name__}: {finish_errors[0]}"
                    )
                finish_counts = Counter(status for status, _, _ in finish_results)
                if finish_counts["ok"] != 1 or finish_counts["stale"] != n_threads - 1:
                    return f"round {r}: unexpected finish_job counts: {dict(finish_counts)}"

                with db.connect(conninfo) as check:
                    u_count = check.execute(
                        "SELECT COUNT(*) FROM usage WHERE job_id = %s", (claimed.job_id,)
                    ).fetchone()
                    l_rows = check.execute(
                        "SELECT amount_micro FROM ledger_entry "
                        "WHERE job_id = %s AND kind = 'charge'",
                        (claimed.job_id,),
                    ).fetchall()
                    assert u_count is not None
                    if int(u_count[0]) != 1:
                        return f"round {r}: expected 1 usage row, got {u_count[0]}"
                    if len(l_rows) != 1 or int(l_rows[0][0]) != -250:
                        return f"round {r}: expected single -250 charge, got {l_rows}"

                violations = db.check_invariants(conninfo)
                if violations:
                    return f"round {r}: {_format_violations(violations)}"
        finally:
            for c in conns:
                c.close()
        return None

    return _run_timed("double_delivery", _body)


def scenario_throttle_storm(conninfo: str) -> ScenarioResult:
    """Drive persistent and transient 429 bursts through a worker to verify budget and pacing."""

    def _body() -> str | None:
        worker_cli = db.locate_worker_cli()
        worker_env = {**os.environ, "DATABASE_URL": conninfo}

        def run_worker(
            provider_url: str,
            log_path: Path,
            concurrency: int,
            max_attempts: int,
            throttle_threshold: int,
            pacing_cooldown_ms: int,
        ) -> tuple[list[dict[str, Any]], str | None]:
            proc = subprocess.run(
                [
                    "node",
                    str(worker_cli),
                    "--provider-url",
                    provider_url,
                    "--concurrency",
                    str(concurrency),
                    "--max-attempts-per-job",
                    str(max_attempts),
                    "--throttle-threshold",
                    str(throttle_threshold),
                    "--pacing-cooldown-ms",
                    str(pacing_cooldown_ms),
                    "--base-backoff-ms",
                    "15",
                    "--max-backoff-ms",
                    "50",
                    "--poll-ms",
                    "15",
                    "--exit-when-idle",
                    "--log",
                    str(log_path),
                ],
                capture_output=True,
                text=True,
                timeout=30.0,
                check=False,
                env=worker_env,
            )
            if proc.returncode != 0:
                return [], f"worker exited with code {proc.returncode}: {proc.stderr.strip()}"
            if not log_path.is_file():
                return [], "worker did not create JSONL log file"
            lines = [line for line in log_path.read_text(encoding="utf-8").splitlines() if line]
            return [json.loads(line) for line in lines], None

        def check_jsonl_shape(records: list[dict[str, Any]]) -> str | None:
            for rec in records:
                if rec.get("type") == "call_attempt":
                    if "breaker" in rec or "breakerState" in rec:
                        return f"call_attempt leaked breaker state: {rec}"
                    cost = rec.get("costMicro")
                    if not isinstance(cost, int) or isinstance(cost, bool) or cost < 0:
                        return f"invalid costMicro on call_attempt: {rec}"
            return None

        # Phase A: Persistent 429 storm proves per-job retry budget caps attempts at exact limit.
        db.reset_db(conninfo)
        budget_limit = 4
        with db.connect(conninfo) as setup:
            db.create_member(setup, "m1", max_running=5)
            db.grant_credit(setup, "m1", 2_000)
            for _ in range(2):
                st, _ = db.admit_job(setup, "m1", hold_micro=200, max_attempts=1)
                if st != "admitted":
                    return f"phase A setup admit failed: {st}"

        def always_429(_req: ProviderRequest, _seq: int) -> ErrorResponse:
            return ErrorResponse(status=429, message="rate limited", retry_after="0")

        with (
            LocalProvider(always_429) as provider_a,
            tempfile.TemporaryDirectory() as tmpdir_a,
        ):
            recs_a, err_a = run_worker(
                provider_a.url, Path(tmpdir_a) / "a.jsonl", 2, budget_limit, 3, 60
            )
            if err_a is not None:
                return f"phase A: {err_a}"

        shape_err = check_jsonl_shape(recs_a)
        if shape_err is not None:
            return f"phase A: {shape_err}"

        attempts_a: Counter[str] = Counter()
        for rec in recs_a:
            if rec.get("type") == "call_attempt":
                if rec.get("outcome") != "rate_limited":
                    return f"phase A: expected rate_limited outcome, got {rec}"
                attempts_a[str(rec.get("jobId"))] += 1

        if len(attempts_a) != 2 or any(c != budget_limit for c in attempts_a.values()):
            return (
                f"phase A: expected each of 2 jobs to stop at exactly {budget_limit} attempts, "
                f"got {dict(attempts_a)}"
            )
        if not any(
            r.get("type") == "breaker_transition" and r.get("to") == "open_pacing" for r in recs_a
        ):
            return "phase A: expected breaker_transition to open_pacing"

        with db.connect(conninfo) as check:
            states_a = [str(r[0]) for r in check.execute("SELECT state FROM job").fetchall()]
            if states_a != ["failed", "failed"]:
                return f"phase A: expected both jobs failed, got {states_a}"
        violations_a = db.check_invariants(conninfo)
        if violations_a:
            return f"phase A: {_format_violations(violations_a)}"

        # Phase B: Transient 429 burst proves open_pacing -> half_open -> closed recovery.
        db.reset_db(conninfo)
        recovery_budget = 5
        with db.connect(conninfo) as setup:
            db.create_member(setup, "m1", max_running=10)
            db.grant_credit(setup, "m1", 5_000)
            for _ in range(4):
                st, _ = db.admit_job(setup, "m1", hold_micro=200, max_attempts=2)
                if st != "admitted":
                    return f"phase B setup admit failed: {st}"

        def transient_429(_req: ProviderRequest, seq: int) -> ErrorResponse | StreamResponse:
            # Match concurrency=4 so a 200 cannot settle before three 429s open the breaker.
            if seq <= 4:
                return ErrorResponse(status=429, message="rate limited", retry_after="0")
            return StreamResponse(
                chunks=("ok-", "reply"),
                input_tokens=10,
                output_tokens=5,
                cost_micro=100,
            )

        with (
            LocalProvider(transient_429) as provider_b,
            tempfile.TemporaryDirectory() as tmpdir_b,
        ):
            recs_b, err_b = run_worker(
                provider_b.url, Path(tmpdir_b) / "b.jsonl", 4, recovery_budget, 3, 120
            )
            if err_b is not None:
                return f"phase B: {err_b}"

        shape_err = check_jsonl_shape(recs_b)
        if shape_err is not None:
            return f"phase B: {shape_err}"

        transitions_b = [
            (str(r.get("from")), str(r.get("to")))
            for r in recs_b
            if r.get("type") == "breaker_transition"
        ]
        for expected_edge in (
            ("closed", "open_pacing"),
            ("open_pacing", "half_open"),
            ("half_open", "closed"),
        ):
            if expected_edge not in transitions_b:
                return f"phase B: missing breaker transition {expected_edge}; saw {transitions_b}"

        attempts_b: Counter[str] = Counter()
        saw_429 = False
        for rec in recs_b:
            if rec.get("type") == "call_attempt":
                attempts_b[str(rec.get("jobId"))] += 1
                if rec.get("outcome") == "rate_limited":
                    saw_429 = True
        if not saw_429:
            return "phase B: expected rate_limited attempts in JSONL"
        if any(c > recovery_budget for c in attempts_b.values()):
            return f"phase B: job exceeded retry budget {recovery_budget}: {dict(attempts_b)}"

        with db.connect(conninfo) as check:
            states_b = [str(r[0]) for r in check.execute("SELECT state FROM job").fetchall()]
            if states_b != ["succeeded"] * 4:
                return f"phase B: expected all 4 jobs succeeded, got {states_b}"

        violations_b = db.check_invariants(conninfo)
        if violations_b:
            return f"phase B: {_format_violations(violations_b)}"
        return None

    return _run_timed("throttle_storm", _body)


ALL_SCENARIOS: dict[str, ScenarioFn] = {
    "cap_race": scenario_cap_race,
    "last_dollar": scenario_last_dollar,
    "late_usage": scenario_late_usage,
    "worker_killed": scenario_worker_killed,
    "late_finisher": scenario_late_finisher,
    "sweep_race": scenario_sweep_race,
    "double_delivery": scenario_double_delivery,
    "throttle_storm": scenario_throttle_storm,
}


def run_all_scenarios(
    conninfo: str,
    scenario_names: list[str] | None = None,
) -> list[ScenarioResult]:
    """Run the selected (or all) scenarios in order."""
    names = scenario_names if scenario_names is not None else list(ALL_SCENARIOS)
    results: list[ScenarioResult] = []
    for name in names:
        fn = ALL_SCENARIOS[name]
        results.append(fn(conninfo))
    return results
