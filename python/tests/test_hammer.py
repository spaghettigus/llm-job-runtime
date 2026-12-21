"""Pytest integration suite for all 8 hammer scenarios and all 6 broken SQL variants."""

from __future__ import annotations

import pytest

from llm_job_hammer import db
from llm_job_hammer.broken import BROKEN_VARIANTS, run_broken_variant, variant_diff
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
    diff = variant_diff(variant_file)
    assert 1 <= len(diff) <= 4, (
        f"{variant_file} drifted from functions.sql ({len(diff)} lines): {diff}"
    )
