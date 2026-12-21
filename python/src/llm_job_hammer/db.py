"""PostgreSQL connection and schema helpers for llm-job-hammer."""

from __future__ import annotations

import json
import os
from dataclasses import dataclass
from datetime import datetime, timedelta
from pathlib import Path
from typing import Any, cast

import psycopg


@dataclass(frozen=True)
class ClaimedJobRow:
    job_id: int
    member_id: str
    org_id: str | None
    hold_micro: int
    attempt: int
    max_attempts: int
    lease_until: datetime


def locate_repo_root() -> Path:
    """Locate the repository root containing sql/schema.sql."""
    candidates = [Path(__file__).resolve(), Path.cwd().resolve()]
    for start in candidates:
        for parent in (start, *start.parents):
            if (parent / "sql" / "schema.sql").is_file():
                return parent
    raise FileNotFoundError("Could not locate repository root containing sql/schema.sql")


def locate_sql_dir() -> Path:
    """Return the path to the repository's sql/ directory."""
    return locate_repo_root() / "sql"


def locate_worker_cli() -> Path:
    """Return the path to typescript/dist/worker-cli.js."""
    path = locate_repo_root() / "typescript" / "dist" / "worker-cli.js"
    if not path.is_file():
        raise FileNotFoundError(
            f"Built worker CLI not found at {path}. Run `pnpm build` in typescript/ first."
        )
    return path


def get_database_url(database_url: str | None = None) -> str:
    """Resolve DATABASE_URL from an explicit argument or the environment."""
    url = database_url or os.environ.get("DATABASE_URL")
    if not url:
        raise RuntimeError(
            "DATABASE_URL is not set; pass --database-url or run via scripts/with-pg.sh"
        )
    return url


def connect(conninfo: str) -> psycopg.Connection[tuple[Any, ...]]:
    """Open a READ COMMITTED, autocommit PostgreSQL connection with bounded lock/query timeouts."""
    conn = psycopg.connect(conninfo, autocommit=True)
    conn.execute("SET SESSION CHARACTERISTICS AS TRANSACTION ISOLATION LEVEL READ COMMITTED")
    conn.execute("SET statement_timeout = '15s'")
    conn.execute("SET lock_timeout = '10s'")
    return conn


def apply_sql_file(conninfo: str, path: Path) -> None:
    """Execute a SQL file against the database."""
    sql_text = path.read_text(encoding="utf-8")
    with connect(conninfo) as conn:
        conn.execute(sql_text)


def apply_schema(conninfo: str) -> None:
    """Apply sql/schema.sql and sql/functions.sql."""
    sql_dir = locate_sql_dir()
    apply_sql_file(conninfo, sql_dir / "schema.sql")
    apply_sql_file(conninfo, sql_dir / "functions.sql")


def reset_db(conninfo: str) -> None:
    """Truncate all runtime tables and restart identity sequences."""
    with connect(conninfo) as conn:
        conn.execute(
            "TRUNCATE ledger_entry, usage, job, wallet, member, org RESTART IDENTITY CASCADE"
        )


def check_invariants(conninfo: str) -> list[tuple[str, str]]:
    """Run sql/invariants.sql and return any (invariant, detail) violations."""
    sql_text = (locate_sql_dir() / "invariants.sql").read_text(encoding="utf-8")
    with connect(conninfo) as conn, conn.cursor() as cur:
        cur.execute(sql_text)
        return [(str(row[0]), str(row[1])) for row in cur.fetchall()]


def create_org(conn: psycopg.Connection[tuple[Any, ...]], org_id: str, max_running: int) -> None:
    conn.execute("INSERT INTO org (id, max_running) VALUES (%s, %s)", (org_id, max_running))


def create_member(
    conn: psycopg.Connection[tuple[Any, ...]],
    member_id: str,
    max_running: int,
    org_id: str | None = None,
) -> None:
    conn.execute(
        "INSERT INTO member (id, org_id, max_running) VALUES (%s, %s, %s)",
        (member_id, org_id, max_running),
    )
    conn.execute("INSERT INTO wallet (member_id) VALUES (%s)", (member_id,))


def grant_credit(
    conn: psycopg.Connection[tuple[Any, ...]], member_id: str, amount_micro: int
) -> int:
    row = conn.execute("SELECT grant_credit(%s, %s)", (member_id, amount_micro)).fetchone()
    assert row is not None
    return int(row[0])


def admit_job(
    conn: psycopg.Connection[tuple[Any, ...]],
    member_id: str,
    hold_micro: int,
    max_attempts: int = 3,
) -> tuple[str, int | None]:
    row = conn.execute(
        "SELECT status, job_id FROM admit_job(%s, %s, %s)",
        (member_id, hold_micro, max_attempts),
    ).fetchone()
    assert row is not None
    return str(row[0]), (int(row[1]) if row[1] is not None else None)


def claim_job(
    conn: psycopg.Connection[tuple[Any, ...]],
    lease: timedelta,
    now: datetime | None = None,
) -> ClaimedJobRow | None:
    if now is None:
        row = conn.execute(
            "SELECT job_id, member_id, org_id, hold_micro, attempt, max_attempts, lease_until "
            "FROM claim_job(%s)",
            (lease,),
        ).fetchone()
    else:
        row = conn.execute(
            "SELECT job_id, member_id, org_id, hold_micro, attempt, max_attempts, lease_until "
            "FROM claim_job(%s, %s)",
            (lease, now),
        ).fetchone()
    if row is None:
        return None
    return ClaimedJobRow(
        job_id=int(row[0]),
        member_id=str(row[1]),
        org_id=str(row[2]) if row[2] is not None else None,
        hold_micro=int(row[3]),
        attempt=int(row[4]),
        max_attempts=int(row[5]),
        lease_until=cast(datetime, row[6]),
    )


def renew_lease(
    conn: psycopg.Connection[tuple[Any, ...]],
    job_id: int,
    attempt: int,
    lease: timedelta,
    now: datetime | None = None,
) -> tuple[str, datetime | None]:
    if now is None:
        row = conn.execute(
            "SELECT status, lease_until FROM renew_lease(%s, %s, %s)",
            (job_id, attempt, lease),
        ).fetchone()
    else:
        row = conn.execute(
            "SELECT status, lease_until FROM renew_lease(%s, %s, %s, %s)",
            (job_id, attempt, lease, now),
        ).fetchone()
    assert row is not None
    return str(row[0]), cast(datetime | None, row[1])


def record_usage(
    conn: psycopg.Connection[tuple[Any, ...]],
    job_id: int,
    attempt: int,
    call_id: str,
    cost_micro: int,
) -> str:
    row = conn.execute(
        "SELECT record_usage(%s, %s, %s, %s)",
        (job_id, attempt, call_id, cost_micro),
    ).fetchone()
    assert row is not None
    return str(row[0])


def finish_job(
    conn: psycopg.Connection[tuple[Any, ...]],
    job_id: int,
    attempt: int,
    succeeded: bool,
    result: Any = None,
    failure: str | None = None,
    now: datetime | None = None,
) -> tuple[str, int, int]:
    result_json = json.dumps(result) if result is not None else None
    if now is None:
        row = conn.execute(
            "SELECT status, charged_micro, absorbed_micro "
            "FROM finish_job(%s, %s, %s, %s::jsonb, %s)",
            (job_id, attempt, succeeded, result_json, failure),
        ).fetchone()
    else:
        row = conn.execute(
            "SELECT status, charged_micro, absorbed_micro "
            "FROM finish_job(%s, %s, %s, %s::jsonb, %s, %s)",
            (job_id, attempt, succeeded, result_json, failure, now),
        ).fetchone()
    assert row is not None
    return str(row[0]), int(row[1]), int(row[2])


def sweep_job(
    conn: psycopg.Connection[tuple[Any, ...]],
    now: datetime | None = None,
) -> int | None:
    if now is None:
        row = conn.execute("SELECT sweep_job()").fetchone()
    else:
        row = conn.execute("SELECT sweep_job(%s)", (now,)).fetchone()
    assert row is not None
    return int(row[0]) if row[0] is not None else None
