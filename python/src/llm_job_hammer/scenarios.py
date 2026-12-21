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
from collections.abc import Callable, Iterator
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from functools import partial
from pathlib import Path
from typing import Any

import psycopg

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


@contextlib.contextmanager
def _connections(conninfo: str, count: int) -> Iterator[list[psycopg.Connection[tuple[Any, ...]]]]:
    conns = [db.connect(conninfo) for _ in range(count)]
    try:
        yield conns
    finally:
        for conn in conns:
            conn.close()


def _invariant_error(conninfo: str, prefix: str = "") -> str | None:
    violations = db.check_invariants(conninfo)
    if not violations:
        return None
    sample = "; ".join(f"{inv}({det})" for inv, det in violations[:5])
    extra = f" (+{len(violations) - 5} more)" if len(violations) > 5 else ""
    lead = f"{prefix}: " if prefix else ""
    return f"{lead}invariant violations: {sample}{extra}"


def run_barrier_threads(
    tasks: list[Callable[[], Any]],
    *,
    join_timeout_s: float = 15.0,
) -> tuple[list[Any], list[Exception]]:
    """Run callables concurrently behind a Barrier and return (results, errors)."""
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
        t.join(timeout=join_timeout_s)
        if t.is_alive():
            with err_lock:
                errors.append(TimeoutError(f"barrier thread {idx} hung beyond {join_timeout_s}s"))
    return results, errors


def _worker_argv(
    worker_cli: Path,
    provider_url: str,
    *,
    lease_ms: int | None = None,
    concurrency: int | None = None,
    max_attempts: int | None = None,
    throttle_threshold: int | None = None,
    pacing_cooldown_ms: int | None = None,
    base_backoff_ms: int | None = None,
    max_backoff_ms: int | None = None,
    poll_ms: int = 20,
    exit_when_idle: bool = False,
    log_path: Path | None = None,
) -> list[str]:
    argv = ["node", str(worker_cli), "--provider-url", provider_url, "--poll-ms", str(poll_ms)]
    opts: tuple[tuple[str, int | None], ...] = (
        ("--lease-ms", lease_ms),
        ("--concurrency", concurrency),
        ("--max-attempts-per-job", max_attempts),
        ("--throttle-threshold", throttle_threshold),
        ("--pacing-cooldown-ms", pacing_cooldown_ms),
        ("--base-backoff-ms", base_backoff_ms),
        ("--max-backoff-ms", max_backoff_ms),
    )
    for flag, value in opts:
        if value is not None:
            argv.extend([flag, str(value)])
    if exit_when_idle:
        argv.append("--exit-when-idle")
    if log_path is not None:
        argv.extend(["--log", str(log_path)])
    return argv


def _first_sql_error(errors: list[Exception], prefix: str) -> str | None:
    if not errors:
        return None
    return f"{prefix}: SQL error: {type(errors[0]).__name__}: {errors[0]}"


def scenario_cap_race(conninfo: str) -> ScenarioResult:
    """Race parallel admissions against solo-member and org concurrency caps."""

    def _body() -> str | None:
        solo_cap, org_cap, n_threads = 3, 4, 16
        with _connections(conninfo, n_threads) as conns:
            for r in range(5):
                # Solo member (no org)
                db.reset_db(conninfo)
                with db.connect(conninfo) as setup:
                    db.create_member(setup, "solo", max_running=solo_cap)
                    db.grant_credit(setup, "solo", 10_000)

                results, errors = run_barrier_threads(
                    [partial(db.admit_job, c, "solo", 100) for c in conns]
                )
                if err := _first_sql_error(errors, f"solo round {r}"):
                    return err
                admitted = sum(1 for status, _ in results if status == "admitted")
                with db.connect(conninfo) as check:
                    active = db.fetch_int(
                        check,
                        "SELECT COUNT(*) FROM job WHERE member_id = 'solo' "
                        "AND state IN ('queued', 'running')",
                    )
                if admitted != solo_cap or active != solo_cap:
                    return (
                        f"solo round {r}: expected admitted={solo_cap} active={solo_cap}, "
                        f"got admitted={admitted} active={active}"
                    )
                if inv := _invariant_error(conninfo, f"solo round {r}"):
                    return inv

                # Org cap across 8 members (2 threads per member)
                db.reset_db(conninfo)
                with db.connect(conninfo) as setup:
                    db.create_org(setup, "org1", max_running=org_cap)
                    for m_idx in range(8):
                        db.create_member(setup, f"m{m_idx}", max_running=5, org_id="org1")
                        db.grant_credit(setup, f"m{m_idx}", 10_000)

                results, errors = run_barrier_threads(
                    [partial(db.admit_job, conns[i], f"m{i // 2}", 100) for i in range(n_threads)]
                )
                if err := _first_sql_error(errors, f"org round {r}"):
                    return err
                admitted = sum(1 for status, _ in results if status == "admitted")
                with db.connect(conninfo) as check:
                    active = db.fetch_int(
                        check,
                        "SELECT COUNT(*) FROM job WHERE org_id = 'org1' "
                        "AND state IN ('queued', 'running')",
                    )
                if admitted != org_cap or active != org_cap:
                    return (
                        f"org round {r}: expected admitted={org_cap} active={org_cap}, "
                        f"got admitted={admitted} active={active}"
                    )
                if inv := _invariant_error(conninfo, f"org round {r}"):
                    return inv
        return None

    return _run_timed("cap_race", _body)


def scenario_last_dollar(conninfo: str) -> ScenarioResult:
    """Race finishing jobs and new admissions against a tight wallet."""

    def _body() -> str | None:
        n_finish, n_admit = 4, 4
        with _connections(conninfo, n_finish + n_admit) as conns:
            for r in range(15):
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
                ] + [partial(db.admit_job, conns[n_finish + i], "m1", 20) for i in range(n_admit)]

                results, errors = run_barrier_threads(tasks)
                if err := _first_sql_error(errors, f"round {r}"):
                    return err
                for i in range(n_finish):
                    fin_status, _, _ = results[i]
                    if fin_status != "ok":
                        return f"round {r}: finish_job[{i}] expected 'ok', got {fin_status!r}"
                for i in range(n_admit):
                    adm_status, _ = results[n_finish + i]
                    if adm_status not in ("admitted", "insufficient_balance"):
                        return f"round {r}: unexpected admit status {adm_status!r}"
                if inv := _invariant_error(conninfo, f"round {r}"):
                    return inv
        return None

    return _run_timed("last_dollar", _body)


def scenario_late_usage(conninfo: str) -> ScenarioResult:
    """Race finish_job against concurrent record_usage calls on the same job."""

    def _body() -> str | None:
        n_usage = 8
        with _connections(conninfo, n_usage + 1) as conns:
            for r in range(15):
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
                ] + [
                    partial(db.record_usage, conns[i + 1], claimed.job_id, 1, f"r{r}-call-{i}", 40)
                    for i in range(n_usage)
                ]
                results, errors = run_barrier_threads(tasks)
                if err := _first_sql_error(errors, f"round {r}"):
                    return err
                if results[0][0] != "ok":
                    return f"round {r}: finish_job expected 'ok', got {results[0][0]!r}"
                for i in range(n_usage):
                    if results[i + 1] != "recorded":
                        return (
                            f"round {r}: record_usage[{i}] expected 'recorded', "
                            f"got {results[i + 1]!r}"
                        )

                with db.connect(conninfo) as check:
                    unsettled = db.fetch_int(
                        check,
                        "SELECT COUNT(*) FROM usage WHERE job_id = %s AND charged_micro IS NULL",
                        (claimed.job_id,),
                    )
                    if unsettled != 0:
                        return f"round {r}: {unsettled} usage rows left with charged_micro NULL"
                    usage_sum = db.fetch_int(
                        check,
                        "SELECT COALESCE(SUM(charged_micro), 0) FROM usage WHERE job_id = %s",
                        (claimed.job_id,),
                    )
                    ledger_charge = db.fetch_int(
                        check,
                        "SELECT COALESCE(-SUM(amount_micro), 0) FROM ledger_entry "
                        "WHERE job_id = %s AND kind = 'charge'",
                        (claimed.job_id,),
                    )
                    if usage_sum != ledger_charge:
                        return (
                            f"round {r}: usage charged {usage_sum} != ledger charge {ledger_charge}"
                        )
                if inv := _invariant_error(conninfo, f"round {r}"):
                    return inv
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
                    _worker_argv(worker_cli, provider.url, lease_ms=300),
                    stdout=subprocess.DEVNULL,
                    stderr=subprocess.DEVNULL,
                    env=worker_env,
                )
                if not first_chunk_sent.wait(timeout=10.0):
                    return "worker 1 did not receive first SSE chunk within 10s"

                # Kill worker 1 mid-stream after the first SSE chunk is written.
                w1.kill()
                w1_rc = w1.wait(timeout=5.0)
                w1 = None
                release_hold.set()
                if w1_rc != -signal.SIGKILL:
                    return f"expected worker 1 to die by SIGKILL, got exit code {w1_rc}"

                # Wait past the 300ms lease expiry so worker 2 can reclaim attempt 2.
                time.sleep(0.45)

                w2 = subprocess.Popen(
                    _worker_argv(worker_cli, provider.url, lease_ms=300, exit_when_idle=True),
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
            state, attempt = db.fetch_one(
                check, "SELECT state, attempt FROM job WHERE id = %s", (job_id,)
            )
            if str(state) != "succeeded" or int(attempt) != 2:
                return f"expected job (succeeded, attempt=2), got ({state}, attempt={attempt})"

            balance, held = db.fetch_one(
                check, "SELECT balance_micro, held_micro FROM wallet WHERE member_id = 'm1'"
            )
            if int(balance) != 1_600 or int(held) != 0:
                return (
                    f"expected wallet (balance=1600, held=0), got (balance={balance}, held={held})"
                )

            charges = check.execute(
                "SELECT amount_micro FROM ledger_entry WHERE job_id = %s AND kind = 'charge'",
                (job_id,),
            ).fetchall()
            if len(charges) != 1 or int(charges[0][0]) != -400:
                return f"expected single charge of -400, got {charges}"

        return _invariant_error(conninfo)

    return _run_timed("worker_killed", _body)


def scenario_late_finisher(conninfo: str) -> ScenarioResult:
    """Verify a stale attempt finishing after reclaim returns stale and does not overwrite."""

    def _body() -> str | None:
        with db.connect(conninfo) as conn:
            for r in range(5):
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

                mid_state, mid_attempt = db.fetch_one(
                    conn, "SELECT state, attempt FROM job WHERE id = %s", (jid,)
                )
                if str(mid_state) != "running" or int(mid_attempt) != 2:
                    return (
                        f"round {r}: job should still be running on attempt 2, "
                        f"got ({mid_state}, {mid_attempt})"
                    )

                win_status, charged, absorbed = db.finish_job(
                    conn, jid, 2, True, result="from-attempt-2", now=t1
                )
                if win_status != "ok" or charged != 120 or absorbed != 250:
                    return (
                        f"round {r}: winning finish expected ('ok', 120, 250), "
                        f"got ({win_status!r}, {charged}, {absorbed})"
                    )

                final_state, final_attempt, final_result = db.fetch_one(
                    conn, "SELECT state, attempt, result FROM job WHERE id = %s", (jid,)
                )
                if (
                    str(final_state) != "succeeded"
                    or int(final_attempt) != 2
                    or final_result != "from-attempt-2"
                ):
                    return (
                        f"round {r}: unexpected final job row: "
                        f"({final_state}, {final_attempt}, {final_result})"
                    )
                if inv := _invariant_error(conninfo, f"round {r}"):
                    return inv
        return None

    return _run_timed("late_finisher", _body)


def scenario_sweep_race(conninfo: str) -> ScenarioResult:
    """Race sweep_job against finish_job on an expired out-of-attempts job."""

    def _body() -> str | None:
        with _connections(conninfo, 4) as conns:
            for r in range(15):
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

                    # Claim order is FIFO: claim the extra job on a long lease first, then the
                    # target with an expired lease.
                    t_past = datetime.now(UTC) - timedelta(seconds=10)
                    c_extra = db.claim_job(setup, timedelta(hours=1), now=t_past)
                    c_target = db.claim_job(setup, timedelta(milliseconds=1), now=t_past)
                    if c_extra is None or c_target is None or c_target.job_id != target_id:
                        return f"round {r}: unexpected claim order: {c_extra}, {c_target}"
                    db.record_usage(setup, target_id, 1, f"r{r}-call", 100)

                results, errors = run_barrier_threads(
                    [
                        partial(db.sweep_job, conns[0]),
                        partial(db.sweep_job, conns[1]),
                        partial(db.finish_job, conns[2], target_id, 1, True, result={"won": True}),
                        partial(db.sweep_job, conns[3]),
                    ]
                )
                if err := _first_sql_error(errors, f"round {r}"):
                    return err

                swept_ids = [res for res in (results[0], results[1], results[3]) if res is not None]
                fin_status, _, _ = results[2]

                with db.connect(conninfo) as check:
                    state = str(
                        db.fetch_one(check, "SELECT state FROM job WHERE id = %s", (target_id,))[0]
                    )
                    balance, held = db.fetch_one(
                        check, "SELECT balance_micro, held_micro FROM wallet WHERE member_id = 'm1'"
                    )
                    if int(held) != 500:
                        return f"round {r}: expected held_micro=500, got {held}"
                    if fin_status == "ok":
                        if swept_ids or state != "succeeded" or int(balance) != 1_900:
                            return (
                                f"round {r}: status mismatch: finish='ok' but "
                                f"swept={swept_ids} state={state} balance={balance}"
                            )
                    elif fin_status == "stale":
                        if swept_ids != [target_id] or state != "failed" or int(balance) != 2_000:
                            return (
                                f"round {r}: status mismatch: finish='stale' but "
                                f"swept={swept_ids} state={state} balance={balance}"
                            )
                    else:
                        return f"round {r}: unexpected finish status {fin_status!r}"
                if inv := _invariant_error(conninfo, f"round {r}"):
                    return inv
        return None

    return _run_timed("sweep_race", _body)


def scenario_double_delivery(conninfo: str) -> ScenarioResult:
    """Send identical record_usage and finish_job calls from 6 concurrent connections."""

    def _body() -> str | None:
        n_threads = 6
        with _connections(conninfo, n_threads) as conns:
            for r in range(5):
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
                usage_results, usage_errors = run_barrier_threads(
                    [
                        partial(db.record_usage, conns[i], claimed.job_id, 1, call_id, 250)
                        for i in range(n_threads)
                    ]
                )
                if err := _first_sql_error(usage_errors, f"round {r}"):
                    return err
                usage_counts = Counter(usage_results)
                if usage_counts["recorded"] != 1 or usage_counts["duplicate"] != n_threads - 1:
                    return f"round {r}: unexpected record_usage counts: {dict(usage_counts)}"

                finish_results, finish_errors = run_barrier_threads(
                    [
                        partial(db.finish_job, conns[i], claimed.job_id, 1, True, result={"r": r})
                        for i in range(n_threads)
                    ]
                )
                if err := _first_sql_error(finish_errors, f"round {r}"):
                    return err
                finish_counts = Counter(status for status, _, _ in finish_results)
                if finish_counts["ok"] != 1 or finish_counts["stale"] != n_threads - 1:
                    return f"round {r}: unexpected finish_job counts: {dict(finish_counts)}"

                with db.connect(conninfo) as check:
                    u_count = db.fetch_int(
                        check, "SELECT COUNT(*) FROM usage WHERE job_id = %s", (claimed.job_id,)
                    )
                    l_rows = check.execute(
                        "SELECT amount_micro FROM ledger_entry "
                        "WHERE job_id = %s AND kind = 'charge'",
                        (claimed.job_id,),
                    ).fetchall()
                    if u_count != 1:
                        return f"round {r}: expected 1 usage row, got {u_count}"
                    if len(l_rows) != 1 or int(l_rows[0][0]) != -250:
                        return f"round {r}: expected single -250 charge, got {l_rows}"
                if inv := _invariant_error(conninfo, f"round {r}"):
                    return inv
        return None

    return _run_timed("double_delivery", _body)


def _run_worker_jsonl(
    worker_cli: Path,
    conninfo: str,
    provider_url: str,
    log_path: Path,
    *,
    concurrency: int,
    max_attempts: int,
    throttle_threshold: int,
    pacing_cooldown_ms: int,
) -> tuple[list[dict[str, Any]], str | None]:
    argv = _worker_argv(
        worker_cli,
        provider_url,
        concurrency=concurrency,
        max_attempts=max_attempts,
        throttle_threshold=throttle_threshold,
        pacing_cooldown_ms=pacing_cooldown_ms,
        base_backoff_ms=15,
        max_backoff_ms=50,
        poll_ms=15,
        exit_when_idle=True,
        log_path=log_path,
    )
    proc = subprocess.run(
        argv,
        capture_output=True,
        text=True,
        timeout=30.0,
        check=False,
        env={**os.environ, "DATABASE_URL": conninfo},
    )
    if proc.returncode != 0:
        return [], f"worker exited with code {proc.returncode}: {proc.stderr.strip()}"
    if not log_path.is_file():
        return [], "worker did not create JSONL log file"
    records: list[dict[str, Any]] = [
        json.loads(line) for line in log_path.read_text(encoding="utf-8").splitlines() if line
    ]
    for rec in records:
        if rec.get("type") == "call_attempt":
            if "breaker" in rec or "breakerState" in rec:
                return [], f"call_attempt leaked breaker state: {rec}"
            cost = rec.get("costMicro")
            if not isinstance(cost, int) or isinstance(cost, bool) or cost < 0:
                return [], f"invalid costMicro on call_attempt: {rec}"
    return records, None


def _throttle_budget_phase(conninfo: str, worker_cli: Path) -> str | None:
    """Persistent 429 storm proves per-job retry budget caps attempts at the exact limit."""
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

    with LocalProvider(always_429) as provider, tempfile.TemporaryDirectory() as tmpdir:
        records, err = _run_worker_jsonl(
            worker_cli,
            conninfo,
            provider.url,
            Path(tmpdir) / "a.jsonl",
            concurrency=2,
            max_attempts=budget_limit,
            throttle_threshold=3,
            pacing_cooldown_ms=60,
        )
        if err is not None:
            return f"phase A: {err}"

    attempts: Counter[str] = Counter()
    for rec in records:
        if rec.get("type") == "call_attempt":
            if rec.get("outcome") != "rate_limited":
                return f"phase A: expected rate_limited outcome, got {rec}"
            attempts[str(rec.get("jobId"))] += 1
    if len(attempts) != 2 or any(c != budget_limit for c in attempts.values()):
        return (
            f"phase A: expected each of 2 jobs to stop at exactly {budget_limit} attempts, "
            f"got {dict(attempts)}"
        )
    if not any(
        r.get("type") == "breaker_transition" and r.get("to") == "open_pacing" for r in records
    ):
        return "phase A: expected breaker_transition to open_pacing"

    with db.connect(conninfo) as check:
        states = [str(r[0]) for r in check.execute("SELECT state FROM job").fetchall()]
        if states != ["failed", "failed"]:
            return f"phase A: expected both jobs failed, got {states}"
    return _invariant_error(conninfo, "phase A")


def _throttle_recovery_phase(conninfo: str, worker_cli: Path) -> str | None:
    """Transient 429 burst proves open_pacing -> half_open -> closed recovery."""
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
            chunks=("ok-", "reply"), input_tokens=10, output_tokens=5, cost_micro=100
        )

    with LocalProvider(transient_429) as provider, tempfile.TemporaryDirectory() as tmpdir:
        records, err = _run_worker_jsonl(
            worker_cli,
            conninfo,
            provider.url,
            Path(tmpdir) / "b.jsonl",
            concurrency=4,
            max_attempts=recovery_budget,
            throttle_threshold=3,
            pacing_cooldown_ms=120,
        )
        if err is not None:
            return f"phase B: {err}"

    transitions = [
        (str(r.get("from")), str(r.get("to")))
        for r in records
        if r.get("type") == "breaker_transition"
    ]
    for edge in (("closed", "open_pacing"), ("open_pacing", "half_open"), ("half_open", "closed")):
        if edge not in transitions:
            return f"phase B: missing breaker transition {edge}; saw {transitions}"

    attempts: Counter[str] = Counter()
    saw_429 = False
    for rec in records:
        if rec.get("type") == "call_attempt":
            attempts[str(rec.get("jobId"))] += 1
            if rec.get("outcome") == "rate_limited":
                saw_429 = True
    if not saw_429:
        return "phase B: expected rate_limited attempts in JSONL"
    if any(c > recovery_budget for c in attempts.values()):
        return f"phase B: job exceeded retry budget {recovery_budget}: {dict(attempts)}"

    with db.connect(conninfo) as check:
        states = [str(r[0]) for r in check.execute("SELECT state FROM job").fetchall()]
        if states != ["succeeded"] * 4:
            return f"phase B: expected all 4 jobs succeeded, got {states}"
    return _invariant_error(conninfo, "phase B")


def scenario_throttle_storm(conninfo: str) -> ScenarioResult:
    """Drive persistent and transient 429 bursts through a worker to verify budget and pacing."""

    def _body() -> str | None:
        worker_cli = db.locate_worker_cli()
        if err := _throttle_budget_phase(conninfo, worker_cli):
            return err
        return _throttle_recovery_phase(conninfo, worker_cli)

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
    return [ALL_SCENARIOS[name](conninfo) for name in names]
