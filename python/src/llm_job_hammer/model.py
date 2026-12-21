"""Pure-Python in-memory reference model of the ledger and dispatch specification."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from typing import Any


@dataclass
class MemberState:
    id: str
    org_id: str | None
    max_running: int


@dataclass
class WalletState:
    balance_micro: int = 0
    held_micro: int = 0


@dataclass
class JobState:
    id: int
    member_id: str
    org_id: str | None
    state: str
    hold_micro: int
    attempt: int
    max_attempts: int
    lease_until: datetime | None = None
    result: Any = None
    failure: str | None = None
    finished_at: datetime | None = None


@dataclass
class UsageState:
    id: int
    call_id: str
    job_id: int
    attempt: int
    cost_micro: int
    charged_micro: int | None


@dataclass(frozen=True)
class LedgerEntryState:
    member_id: str
    job_id: int | None
    kind: str
    amount_micro: int


@dataclass(frozen=True)
class ClaimedJobModel:
    job_id: int
    member_id: str
    org_id: str | None
    hold_micro: int
    attempt: int
    max_attempts: int
    lease_until: datetime


class ReferenceModel:
    """In-memory state machine implementing spec/ledger-and-dispatch.md."""

    def __init__(self, start_time: datetime | None = None) -> None:
        self.now: datetime = (
            start_time if start_time is not None else datetime(2026, 1, 1, 0, 0, 0, tzinfo=UTC)
        )
        self.orgs: dict[str, int] = {}
        self.members: dict[str, MemberState] = {}
        self.wallets: dict[str, WalletState] = {}
        self.jobs: dict[int, JobState] = {}
        self.usage_rows: list[UsageState] = []
        self.usage_by_call_id: dict[str, UsageState] = {}
        self.ledger: list[LedgerEntryState] = []
        self._next_job_id = 1
        self._next_usage_id = 1

    def advance_time(self, delta: timedelta) -> datetime:
        if delta < timedelta(0):
            raise ValueError("delta must be non-negative")
        self.now += delta
        return self.now

    def create_org(self, org_id: str, max_running: int) -> None:
        if max_running < 0:
            raise ValueError("max_running must be >= 0")
        if org_id in self.orgs:
            raise ValueError(f"org {org_id} already exists")
        self.orgs[org_id] = max_running

    def create_member(self, member_id: str, max_running: int, org_id: str | None = None) -> None:
        if max_running < 0:
            raise ValueError("max_running must be >= 0")
        if org_id is not None and org_id not in self.orgs:
            raise ValueError(f"org {org_id} does not exist")
        if member_id in self.members:
            raise ValueError(f"member {member_id} already exists")
        self.members[member_id] = MemberState(id=member_id, org_id=org_id, max_running=max_running)
        self.wallets[member_id] = WalletState()

    def grant_credit(self, member_id: str, amount_micro: int) -> int:
        if amount_micro <= 0:
            raise ValueError("amount_micro must be > 0")
        if member_id not in self.wallets:
            raise KeyError(f"wallet for {member_id} not found")
        wallet = self.wallets[member_id]
        wallet.balance_micro += amount_micro
        self.ledger.append(
            LedgerEntryState(
                member_id=member_id,
                job_id=None,
                kind="grant",
                amount_micro=amount_micro,
            )
        )
        return wallet.balance_micro

    def admit_job(
        self,
        member_id: str,
        hold_micro: int,
        max_attempts: int = 3,
    ) -> tuple[str, int | None]:
        if hold_micro < 0:
            raise ValueError("hold_micro must be >= 0")
        if max_attempts < 1:
            raise ValueError("max_attempts must be >= 1")
        member = self.members[member_id]

        member_active = sum(
            1
            for j in self.jobs.values()
            if j.member_id == member_id and j.state in ("queued", "running")
        )
        if member_active >= member.max_running:
            return ("member_cap", None)

        if member.org_id is not None:
            org_active = sum(
                1
                for j in self.jobs.values()
                if j.org_id == member.org_id and j.state in ("queued", "running")
            )
            if org_active >= self.orgs[member.org_id]:
                return ("org_cap", None)

        wallet = self.wallets[member_id]
        if wallet.balance_micro - wallet.held_micro < hold_micro:
            return ("insufficient_balance", None)

        wallet.held_micro += hold_micro
        job_id = self._next_job_id
        self._next_job_id += 1
        self.jobs[job_id] = JobState(
            id=job_id,
            member_id=member_id,
            org_id=member.org_id,
            state="queued",
            hold_micro=hold_micro,
            attempt=0,
            max_attempts=max_attempts,
        )
        return ("admitted", job_id)

    def claim_job(self, lease: timedelta, now: datetime | None = None) -> ClaimedJobModel | None:
        if lease <= timedelta(0):
            raise ValueError("lease must be > 0")
        t = self.now if now is None else now
        candidates = [
            j
            for j in self.jobs.values()
            if j.attempt < j.max_attempts
            and (
                j.state == "queued"
                or (j.state == "running" and j.lease_until is not None and j.lease_until <= t)
            )
        ]
        if not candidates:
            return None
        candidates.sort(key=lambda j: j.id)
        job = candidates[0]
        job.state = "running"
        job.attempt += 1
        job.lease_until = t + lease
        return ClaimedJobModel(
            job_id=job.id,
            member_id=job.member_id,
            org_id=job.org_id,
            hold_micro=job.hold_micro,
            attempt=job.attempt,
            max_attempts=job.max_attempts,
            lease_until=job.lease_until,
        )

    def renew_lease(
        self,
        job_id: int,
        attempt: int,
        lease: timedelta,
        now: datetime | None = None,
    ) -> tuple[str, datetime | None]:
        if lease <= timedelta(0):
            raise ValueError("lease must be > 0")
        t = self.now if now is None else now
        job = self.jobs.get(job_id)
        if job is None or job.state != "running" or job.attempt != attempt:
            return ("stale", None)
        job.lease_until = t + lease
        return ("ok", job.lease_until)

    def record_usage(
        self,
        job_id: int,
        attempt: int,
        call_id: str,
        cost_micro: int,
    ) -> str:
        if cost_micro < 0 or attempt < 1 or call_id == "":
            raise ValueError("invalid record_usage arguments")
        job = self.jobs.get(job_id)
        if job is None or attempt > job.attempt:
            raise ValueError("job does not exist or attempt exceeds job.attempt")

        existing = self.usage_by_call_id.get(call_id)
        if existing is not None:
            if (
                existing.job_id == job_id
                and existing.attempt == attempt
                and existing.cost_micro == cost_micro
            ):
                return "duplicate"
            raise ValueError(f"call_id {call_id} already recorded with different payload")

        charged = 0 if job.state in ("succeeded", "failed") else None
        usage = UsageState(
            id=self._next_usage_id,
            call_id=call_id,
            job_id=job_id,
            attempt=attempt,
            cost_micro=cost_micro,
            charged_micro=charged,
        )
        self._next_usage_id += 1
        self.usage_rows.append(usage)
        self.usage_by_call_id[call_id] = usage
        return "recorded"

    def finish_job(
        self,
        job_id: int,
        attempt: int,
        succeeded: bool,
        result: Any = None,
        failure: str | None = None,
        now: datetime | None = None,
    ) -> tuple[str, int, int]:
        t = self.now if now is None else now
        job = self.jobs.get(job_id)
        if job is None or job.state != "running" or job.attempt != attempt:
            return ("stale", 0, 0)

        wallet = self.wallets[job.member_id]
        job_usages = [u for u in self.usage_rows if u.job_id == job_id]
        total_cost = sum(u.cost_micro for u in job_usages)
        owed = sum(u.cost_micro for u in job_usages if u.attempt == attempt) if succeeded else 0
        available = (wallet.balance_micro - wallet.held_micro) + job.hold_micro
        charge = min(owed, available)

        wallet.held_micro -= job.hold_micro
        wallet.balance_micro -= charge
        if charge > 0:
            self.ledger.append(
                LedgerEntryState(
                    member_id=job.member_id,
                    job_id=job_id,
                    kind="charge",
                    amount_micro=-charge,
                )
            )

        if succeeded:
            remaining = charge
            for u in job_usages:
                if u.attempt == attempt:
                    alloc = min(u.cost_micro, remaining)
                    u.charged_micro = alloc
                    remaining -= alloc
                else:
                    u.charged_micro = 0
            job.state = "succeeded"
            job.result = result
            job.failure = None
        else:
            for u in job_usages:
                u.charged_micro = 0
            job.state = "failed"
            job.result = None
            job.failure = failure if failure is not None else "failed"

        job.finished_at = t
        return ("ok", charge, total_cost - charge)

    def sweep_job(self, now: datetime | None = None) -> int | None:
        t = self.now if now is None else now
        candidates = [
            j
            for j in self.jobs.values()
            if j.state == "running"
            and j.attempt >= j.max_attempts
            and j.lease_until is not None
            and j.lease_until <= t
        ]
        if not candidates:
            return None
        candidates.sort(key=lambda j: (j.lease_until or t, j.id))
        job = candidates[0]
        wallet = self.wallets[job.member_id]
        wallet.held_micro -= job.hold_micro
        for u in self.usage_rows:
            if u.job_id == job.id and u.charged_micro is None:
                u.charged_micro = 0
        job.state = "failed"
        job.failure = "lease_expired"
        job.result = None
        job.finished_at = t
        return job.id

    def ledger_sum(self, member_id: str) -> int:
        return sum(e.amount_micro for e in self.ledger if e.member_id == member_id)
