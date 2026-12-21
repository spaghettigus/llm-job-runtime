"""Hypothesis stateful model test comparing PostgreSQL against ReferenceModel."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
from typing import Any

import psycopg
import pytest
from hypothesis import settings
from hypothesis import strategies as st
from hypothesis.stateful import RuleBasedStateMachine, invariant, precondition, rule

from llm_job_hammer import db
from llm_job_hammer.model import ReferenceModel

MEMBERS = ("m1", "m2", "m3")


class LedgerStateMachine(RuleBasedStateMachine):
    def __init__(self) -> None:
        super().__init__()
        self.conninfo = db.get_database_url()
        db.reset_db(self.conninfo)
        self.conn: psycopg.Connection[tuple[Any, ...]] = db.connect(self.conninfo)
        self.model = ReferenceModel(start_time=datetime(2026, 1, 1, 0, 0, 0, tzinfo=UTC))
        self.call_seq = 0
        self.recorded_calls: list[tuple[int, int, str, int]] = []

        # Shared org with 2 members + 1 solo member.
        db.create_org(self.conn, "org1", max_running=3)
        self.model.create_org("org1", max_running=3)

        db.create_member(self.conn, "m1", max_running=2, org_id="org1")
        self.model.create_member("m1", max_running=2, org_id="org1")

        db.create_member(self.conn, "m2", max_running=2, org_id="org1")
        self.model.create_member("m2", max_running=2, org_id="org1")

        db.create_member(self.conn, "m3", max_running=2, org_id=None)
        self.model.create_member("m3", max_running=2, org_id=None)

    def teardown(self) -> None:
        self.conn.close()

    @rule(
        member_id=st.sampled_from(MEMBERS),
        amount=st.integers(min_value=1, max_value=500),
    )
    def grant_credit(self, member_id: str, amount: int) -> None:
        pg_bal = db.grant_credit(self.conn, member_id, amount)
        m_bal = self.model.grant_credit(member_id, amount)
        assert pg_bal == m_bal

    @rule(
        member_id=st.sampled_from(MEMBERS),
        hold=st.integers(min_value=0, max_value=300),
        max_attempts=st.integers(min_value=1, max_value=3),
    )
    def admit_job(self, member_id: str, hold: int, max_attempts: int) -> None:
        pg_res = db.admit_job(self.conn, member_id, hold, max_attempts)
        m_res = self.model.admit_job(member_id, hold, max_attempts)
        assert pg_res == m_res

    @rule(lease_s=st.integers(min_value=1, max_value=10))
    def claim_job(self, lease_s: int) -> None:
        lease = timedelta(seconds=lease_s)
        pg_res = db.claim_job(self.conn, lease, now=self.model.now)
        m_res = self.model.claim_job(lease, now=self.model.now)
        if m_res is None:
            assert pg_res is None
        else:
            assert pg_res is not None
            assert pg_res.job_id == m_res.job_id
            assert pg_res.member_id == m_res.member_id
            assert pg_res.org_id == m_res.org_id
            assert pg_res.hold_micro == m_res.hold_micro
            assert pg_res.attempt == m_res.attempt
            assert pg_res.max_attempts == m_res.max_attempts
            assert pg_res.lease_until == m_res.lease_until

    @precondition(lambda self: len(self.model.jobs) > 0)
    @rule(
        job_idx=st.integers(min_value=0, max_value=100),
        attempt_offset=st.integers(min_value=-1, max_value=1),
        lease_s=st.integers(min_value=1, max_value=10),
    )
    def renew_lease(self, job_idx: int, attempt_offset: int, lease_s: int) -> None:
        job_ids = sorted(self.model.jobs)
        job_id = job_ids[job_idx % len(job_ids)]
        job = self.model.jobs[job_id]
        attempt = max(0, job.attempt + attempt_offset)
        lease = timedelta(seconds=lease_s)
        pg_res = db.renew_lease(self.conn, job_id, attempt, lease, now=self.model.now)
        m_res = self.model.renew_lease(job_id, attempt, lease, now=self.model.now)
        assert pg_res == m_res

    @precondition(lambda self: any(j.attempt >= 1 for j in self.model.jobs.values()))
    @rule(
        job_idx=st.integers(min_value=0, max_value=100),
        stale=st.booleans(),
        cost=st.integers(min_value=0, max_value=400),
    )
    def record_usage(self, job_idx: int, stale: bool, cost: int) -> None:
        claimed_jobs = [j for j in self.model.jobs.values() if j.attempt >= 1]
        job = claimed_jobs[job_idx % len(claimed_jobs)]
        attempt = 1 if (stale and job.attempt > 1) else job.attempt
        self.call_seq += 1
        call_id = f"call-{self.call_seq}"
        pg_res = db.record_usage(self.conn, job.id, attempt, call_id, cost)
        m_res = self.model.record_usage(job.id, attempt, call_id, cost)
        assert pg_res == m_res
        self.recorded_calls.append((job.id, attempt, call_id, cost))

    @precondition(lambda self: len(self.recorded_calls) > 0)
    @rule(idx=st.integers(min_value=0, max_value=100))
    def duplicate_usage(self, idx: int) -> None:
        job_id, attempt, call_id, cost = self.recorded_calls[idx % len(self.recorded_calls)]
        pg_res = db.record_usage(self.conn, job_id, attempt, call_id, cost)
        m_res = self.model.record_usage(job_id, attempt, call_id, cost)
        assert pg_res == m_res == "duplicate"

    @precondition(lambda self: len(self.model.jobs) > 0)
    @rule(
        job_idx=st.integers(min_value=0, max_value=100),
        attempt_offset=st.integers(min_value=-1, max_value=1),
        succeeded=st.booleans(),
    )
    def finish_job(self, job_idx: int, attempt_offset: int, succeeded: bool) -> None:
        job_ids = sorted(self.model.jobs)
        job_id = job_ids[job_idx % len(job_ids)]
        job = self.model.jobs[job_id]
        attempt = max(0, job.attempt + attempt_offset)
        result = {"ok": job_id} if succeeded else None
        failure = None if succeeded else "worker_failed"
        pg_res = db.finish_job(
            self.conn,
            job_id,
            attempt,
            succeeded,
            result=result,
            failure=failure,
            now=self.model.now,
        )
        m_res = self.model.finish_job(
            job_id, attempt, succeeded, result=result, failure=failure, now=self.model.now
        )
        assert pg_res == m_res

    @rule()
    def sweep_job(self) -> None:
        pg_res = db.sweep_job(self.conn, now=self.model.now)
        m_res = self.model.sweep_job(now=self.model.now)
        assert pg_res == m_res

    @rule(seconds=st.integers(min_value=1, max_value=12))
    def advance_time(self, seconds: int) -> None:
        self.model.advance_time(timedelta(seconds=seconds))

    @invariant()
    def check_state_matches_model_and_invariants(self) -> None:
        # 1. Wallets
        pg_wallets = {
            str(r[0]): (int(r[1]), int(r[2]))
            for r in self.conn.execute(
                "SELECT member_id, balance_micro, held_micro FROM wallet"
            ).fetchall()
        }
        m_wallets = {mid: (w.balance_micro, w.held_micro) for mid, w in self.model.wallets.items()}
        assert pg_wallets == m_wallets

        # 2. Jobs (full state including result, failure, and finished_at)
        pg_jobs = {
            int(r[0]): (str(r[1]), int(r[2]), int(r[3]), int(r[4]), r[5], r[6], r[7], r[8])
            for r in self.conn.execute(
                "SELECT id, state, attempt, hold_micro, max_attempts, lease_until, "
                "result, failure, finished_at FROM job"
            ).fetchall()
        }
        m_jobs = {
            jid: (
                j.state,
                j.attempt,
                j.hold_micro,
                j.max_attempts,
                j.lease_until,
                j.result,
                j.failure,
                j.finished_at,
            )
            for jid, j in self.model.jobs.items()
        }
        assert pg_jobs == m_jobs

        # 3. Usage rows
        pg_usage = [
            (
                str(r[0]),
                int(r[1]),
                int(r[2]),
                int(r[3]),
                int(r[4]) if r[4] is not None else None,
            )
            for r in self.conn.execute(
                "SELECT call_id, job_id, attempt, cost_micro, charged_micro "
                "FROM usage ORDER BY id ASC"
            ).fetchall()
        ]
        m_usage = [
            (u.call_id, u.job_id, u.attempt, u.cost_micro, u.charged_micro)
            for u in self.model.usage_rows
        ]
        assert pg_usage == m_usage

        # 4. Full ledger entry history (member, job, kind, signed amount) in insertion order
        pg_ledger = [
            (str(r[0]), int(r[1]) if r[1] is not None else None, str(r[2]), int(r[3]))
            for r in self.conn.execute(
                "SELECT member_id, job_id, kind, amount_micro FROM ledger_entry ORDER BY id ASC"
            ).fetchall()
        ]
        m_ledger = [(e.member_id, e.job_id, e.kind, e.amount_micro) for e in self.model.ledger]
        assert pg_ledger == m_ledger

        # 5. Canonical SQL invariants
        violations = db.check_invariants(self.conninfo)
        assert violations == [], f"SQL invariant violations: {violations}"


@pytest.fixture(scope="module", autouse=True)
def _ensure_schema() -> None:
    db.apply_schema(db.get_database_url())


LedgerStateMachine.TestCase.settings = settings(
    max_examples=40,
    stateful_step_count=30,
    deadline=None,
)

TestLedgerModel = LedgerStateMachine.TestCase
