"""Broken-on-purpose SQL variant gate for llm-job-hammer."""

from __future__ import annotations

import difflib
import re
from dataclasses import dataclass

from llm_job_hammer import db
from llm_job_hammer.scenarios import ALL_SCENARIOS

# (variant_file, target_scenario, expected_failure_regex)
BROKEN_VARIANTS: tuple[tuple[str, str, str], ...] = (
    (
        "admit_no_advisory_lock.sql",
        "cap_race",
        r"solo round \d+: expected admitted=3|member_cap_exceeded",
    ),
    (
        "admit_no_org_lock.sql",
        "cap_race",
        r"org round \d+: expected admitted=4|org_cap_exceeded",
    ),
    (
        "finish_no_wallet_lock.sql",
        "last_dollar",
        r"CheckViolation.*wallet|wallet_bounds_violated|wallet_balance_ledger_mismatch|wallet_held_jobs_mismatch",
    ),
    (
        "usage_no_job_lock.sql",
        "late_usage",
        r"charged_micro NULL|usage_unsettled_on_terminal_job",
    ),
    (
        "finish_no_attempt_check.sql",
        "late_finisher",
        r"late finisher expected 'stale'|usage_charged_on_non_winning_attempt",
    ),
    (
        "sweep_no_recheck.sql",
        "sweep_race",
        r"expected held_micro=500|wallet_held_micro_check"
        r"|status mismatch|charge_entry_on_non_succeeded_job",
    ),
)


@dataclass(frozen=True)
class BrokenVariantResult:
    variant: str
    scenario: str
    caught: bool
    elapsed_ms: float
    detail: str


def run_broken_variant(
    conninfo: str,
    variant_file: str,
    scenario_name: str,
    expected_pattern: str = r".+",
) -> BrokenVariantResult:
    """Install one broken SQL variant, run its target scenario, and always restore functions.sql."""
    sql_dir = db.locate_sql_dir()
    broken_path = sql_dir / "broken" / variant_file
    functions_path = sql_dir / "functions.sql"
    scenario_fn = ALL_SCENARIOS[scenario_name]

    try:
        db.apply_sql_file(conninfo, broken_path)
        res = scenario_fn(conninfo)
    finally:
        db.apply_sql_file(conninfo, functions_path)

    matched = (not res.passed) and (re.search(expected_pattern, res.detail, re.DOTALL) is not None)
    detail = res.detail if matched or res.passed else f"wrong failure mode: {res.detail}"
    return BrokenVariantResult(
        variant=variant_file,
        scenario=scenario_name,
        caught=matched,
        elapsed_ms=res.elapsed_ms,
        detail=detail,
    )


def variant_diff(variant_file: str) -> list[str]:
    """Return the changed +/- lines between sql/functions.sql and sql/broken/<variant_file>."""
    sql_dir = db.locate_sql_dir()
    broken_text = (sql_dir / "broken" / variant_file).read_text(encoding="utf-8").strip()
    match = re.match(r"CREATE OR REPLACE FUNCTION\s+(\w+)\(", broken_text)
    if match is None:
        raise ValueError(f"{variant_file} missing CREATE OR REPLACE FUNCTION header")
    fn_name = match.group(1)

    functions_text = (sql_dir / "functions.sql").read_text(encoding="utf-8")
    fn_pattern = re.compile(
        rf"CREATE OR REPLACE FUNCTION\s+{re.escape(fn_name)}\(.*?^\$\$;\s*$",
        re.DOTALL | re.MULTILINE,
    )
    fn_match = fn_pattern.search(functions_text)
    if fn_match is None:
        raise ValueError(f"{fn_name} not found in sql/functions.sql")

    return [
        line
        for line in difflib.unified_diff(
            fn_match.group(0).strip().splitlines(),
            broken_text.splitlines(),
            n=0,
        )
        if line.startswith(("+", "-")) and not line.startswith(("+++", "---"))
    ]


def run_broken_variants(conninfo: str) -> list[BrokenVariantResult]:
    """Run all six broken-on-purpose SQL variants against their target scenarios."""
    return [
        run_broken_variant(conninfo, variant_file, scenario_name, expected_pattern)
        for variant_file, scenario_name, expected_pattern in BROKEN_VARIANTS
    ]
