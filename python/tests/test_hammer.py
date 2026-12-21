"""Pytest integration suite for all 8 hammer scenarios and all 6 broken SQL variants."""

from __future__ import annotations

import difflib
import re

import pytest

from llm_job_hammer import db
from llm_job_hammer.broken import BROKEN_VARIANTS, run_broken_variant
from llm_job_hammer.scenarios import ALL_SCENARIOS


@pytest.fixture(scope="module")
def conninfo() -> str:
    url = db.get_database_url()
    db.apply_schema(url)
    return url


@pytest.mark.parametrize("scenario_name", list(ALL_SCENARIOS))
def test_hammer_scenario(conninfo: str, scenario_name: str) -> None:
    result = ALL_SCENARIOS[scenario_name](conninfo)
    assert result.passed, f"{scenario_name} failed: {result.detail}"


@pytest.mark.parametrize(("variant_file", "scenario_name", "pattern"), list(BROKEN_VARIANTS))
def test_broken_variant_caught(
    conninfo: str, variant_file: str, scenario_name: str, pattern: str
) -> None:
    result = run_broken_variant(conninfo, variant_file, scenario_name, pattern)
    assert result.caught, f"{variant_file} was NOT caught by {scenario_name} ({result.detail})"


@pytest.mark.parametrize(("variant_file", "_scenario", "_pattern"), list(BROKEN_VARIANTS))
def test_broken_variant_stays_minimal_diff(
    variant_file: str, _scenario: str, _pattern: str
) -> None:
    """Prevent sql/broken/*.sql from silently drifting away from sql/functions.sql."""
    sql_dir = db.locate_sql_dir()
    broken_text = (sql_dir / "broken" / variant_file).read_text(encoding="utf-8").strip()
    match = re.match(r"CREATE OR REPLACE FUNCTION\s+(\w+)\(", broken_text)
    assert match is not None, f"{variant_file} missing CREATE OR REPLACE FUNCTION header"
    fn_name = match.group(1)

    functions_text = (sql_dir / "functions.sql").read_text(encoding="utf-8")
    fn_pattern = re.compile(
        rf"CREATE OR REPLACE FUNCTION\s+{re.escape(fn_name)}\(.*?^\$\$;\s*$",
        re.DOTALL | re.MULTILINE,
    )
    fn_match = fn_pattern.search(functions_text)
    assert fn_match is not None, f"{fn_name} not found in sql/functions.sql"

    diff = [
        line
        for line in difflib.unified_diff(
            fn_match.group(0).strip().splitlines(),
            broken_text.splitlines(),
            n=0,
        )
        if line.startswith(("+", "-")) and not line.startswith(("+++", "---"))
    ]
    assert 1 <= len(diff) <= 4, (
        f"{variant_file} drifted from functions.sql ({len(diff)} lines): {diff}"
    )
