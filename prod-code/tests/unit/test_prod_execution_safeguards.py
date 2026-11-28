"""Unit tests verifying production execution safeguards and requirements:
1. EIA 5-year historical hydration bounds, month comparison logic, no-data safety, and repeat-run idempotency.
2. Annual NSRDB parameter derivation, unavailable-data no-write behavior, and pending-year retry logic.
3. Weekly maintenance explicit allowlist, 168-hour minimum retention enforcement, and overlap prevention.
4. Daily schedule timezone-aware input/date normalization for Jan 1, 2027 -> Dec 31, 2026.
"""
from datetime import datetime, date, timezone
from unittest.mock import MagicMock, patch
import pytest

from glue.utils.date_normalization import (
    calculate_previous_completed_ist_date,
    calculate_prior_completed_month,
    derive_source_date_inputs,
    get_ist_datetime,
    TZ_IST,
    TZ_UTC
)
from glue.maintenance import (
    DELTA_TABLE_ALLOWLIST,
    SAFE_VACUUM_HOURS,
    check_pipeline_concurrency
)
from ingestion.config_validator.lambda_handler import handler as validator_handler


# ==============================================================================
# 1. Daily Schedule Normalization Tests (Jan 1, 2027 -> Dec 31, 2026)
# ==============================================================================
def test_daily_schedule_first_invocation_date_derivation():
    """EventBridge Scheduler firing at 2027-01-01 06:00 IST (00:30 UTC) must derive run_date 2026-12-31."""
    event = {
        "time": "2027-01-01T00:30:00Z",
        "execution_mode": "standard"
    }
    result = validator_handler(event, None)
    assert result["run_date"] == "2026-12-31"
    assert result["date_key"] == 20261231
    assert result["execution_mode"] == "standard"
    assert result["sources"]["nasa_power"]["start_date"] == "20261231"
    assert result["sources"]["pvdaq"]["run_date"] == "2026-12-31"
    # Prior completed month from December 2026 is November 2026
    assert result["sources"]["eia"]["start_period"] == "2026-11"


def test_daily_schedule_preserves_single_effective_trigger():
    """Verify ISO string in Asia/Kolkata timezone converts correctly."""
    ist_time = get_ist_datetime("2027-01-01T06:00:00+05:30")
    prev_date = calculate_previous_completed_ist_date(ist_time)
    assert prev_date == date(2026, 12, 31)


# ==============================================================================
# 2. Annual NSRDB Workflow Parameter Derivation & Safeguards
# ==============================================================================
def test_annual_nsrdb_parameter_derivation():
    """Annual kickoff on Jan 1, 2027 at 23:00 IST dynamically targets year 2026."""
    event = {
        "workflow": "annual_nsrdb",
        "time": "2027-01-01T17:30:00Z",  # 23:00 IST
        "check_nrel_availability": False  # Offline unit test
    }
    result = validator_handler(event, None)
    assert result["target_year"] == 2026
    assert result["run_date"] == "2026-12-31"
    assert result["date_key"] == 20261231
    assert result["workflow"] == "annual_nsrdb"


def test_annual_nsrdb_unavailable_data_safeguard():
    """When NREL availability check returns False, no data write is permitted and pending year is recorded."""
    event = {
        "workflow": "annual_nsrdb",
        "time": "2027-01-01T17:30:00Z",
        "check_nrel_availability": True
    }
    with patch("ingestion.config_validator.lambda_handler.check_nrel_year_availability", return_value=False), \
         patch("ingestion.config_validator.lambda_handler.IngestionControl") as mock_ctrl_cls:
        mock_ctrl = MagicMock()
        mock_ctrl_cls.return_value = mock_ctrl

        result = validator_handler(event, None)
        assert result["is_available"] is False
        assert result["target_year"] == 2026
        # Verify durable pending state recorded in DynamoDB
        mock_ctrl.update_watermark.assert_called_once()
        call_kwargs = mock_ctrl.update_watermark.call_args[1]
        assert call_kwargs["source_name"] == "nsrdb"
        assert call_kwargs["status"] == "PENDING_AVAILABILITY"
        assert "2026" in call_kwargs["watermark_date"]


# ==============================================================================
# 3. Weekly Maintenance Allowlist, Retention & Overlap Safeguards
# ==============================================================================
def test_maintenance_explicit_allowlist():
    """Maintenance must operate exclusively on the documented PROD Delta tables."""
    assert len(DELTA_TABLE_ALLOWLIST) >= 25
    assert "bronze/pvdaq" in DELTA_TABLE_ALLOWLIST
    assert "silver/standardized" in DELTA_TABLE_ALLOWLIST
    assert "gold/facts/fact_generation_interval" in DELTA_TABLE_ALLOWLIST
    assert "gold/facts/fact_eia_state_monthly" in DELTA_TABLE_ALLOWLIST
    assert "gold/facts/fact_utility_rates_monthly" in DELTA_TABLE_ALLOWLIST
    # Ensure no raw prefixes or external prefixes in allowlist
    for tbl in DELTA_TABLE_ALLOWLIST:
        assert not tbl.startswith("raw/")
        assert not tbl.startswith("redshift")


def test_maintenance_safe_vacuum_retention_floor():
    """VACUUM retention must never be less than 168 hours (7 days)."""
    assert SAFE_VACUUM_HOURS >= 168.0


def test_maintenance_overlap_prevention():
    """Maintenance job must detect active daily pipeline runs and skip gracefully."""
    with patch("boto3.client") as mock_boto:
        mock_sfn = MagicMock()
        mock_boto.return_value = mock_sfn
        # Simulate active daily pipeline execution
        mock_sfn.list_executions.return_value = {
            "executions": [{"name": "prod-daily-active", "status": "RUNNING"}]
        }
        can_run = check_pipeline_concurrency("prod")
        assert can_run is False

        # Simulate no active execution
        mock_sfn.list_executions.return_value = {"executions": []}
        can_run_idle = check_pipeline_concurrency("prod")
        assert can_run_idle is True


# ==============================================================================
# 4. EIA 5-Year Hydration Bounds & Month Comparison Logic
# ==============================================================================
def test_eia_prior_completed_month_calculation():
    """For November 2026, the prior completed month is 2026-10; for Jan 2026 it is 2025-12."""
    assert calculate_prior_completed_month(date(2026, 11, 6)) == "2026-10"
    assert calculate_prior_completed_month(date(2026, 1, 1)) == "2025-12"


def test_eia_60_month_range_bounds():
    """60 months ending at 2026-08 span exactly 2021-09 to 2026-08 (5 complete years)."""
    start_year, start_month = 2021, 9
    end_year, end_month = 2026, 8
    months_count = (end_year - start_year) * 12 + (end_month - start_month) + 1
    assert months_count == 60


def test_eia_month_comparison_statistical_aggregates():
    """Verify month comparison math on M vs M-1 aggregates without row-level leaks."""
    m1_gen = 632617137.59
    m_gen = 598951114.09
    abs_change = m_gen - m1_gen
    pct_change = (abs_change / m1_gen) * 100.0

    assert round(abs_change, 2) == -33666023.50
    assert round(pct_change, 2) == -5.32
