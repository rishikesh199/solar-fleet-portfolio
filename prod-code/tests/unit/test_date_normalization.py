"""Unit tests for timezone-aware date normalization and source contract derivation."""
import pytest
from datetime import datetime, date, timezone
from glue.utils.date_normalization import (
    calculate_previous_completed_ist_date,
    calculate_prior_completed_month,
    derive_source_date_inputs,
    get_ist_datetime
)


def test_standard_daily_schedule_november_9():
    """Verify that a run firing at 00:30 UTC on Nov 9, 2026 maps to Nov 8, 2026 IST."""
    event_time_utc = "2026-11-09T00:30:00Z"
    
    # 1. Verify IST conversion
    ist_dt = get_ist_datetime(event_time_utc)
    assert ist_dt.year == 2026
    assert ist_dt.month == 11
    assert ist_dt.day == 9
    assert ist_dt.hour == 6
    assert ist_dt.minute == 0
    
    # 2. Verify previous completed day
    target_date = calculate_previous_completed_ist_date(event_time_utc)
    assert target_date == date(2026, 11, 8)
    
    # 3. Verify contracts derived from EventBridge payload
    event = {"time": event_time_utc, "execution_mode": "standard", "target_site_id": "2105"}
    result = derive_source_date_inputs(event)
    
    assert result["run_date"] == "2026-11-08"
    assert result["date_key"] == 20261108
    assert result["execution_mode"] == "standard"
    assert result["is_canary"] is False
    assert result["target_site_id"] == "2105"
    
    # NSRDB Contract: requests full year 2026
    nsrdb = result["sources"]["nsrdb"]
    assert nsrdb["target_year"] == 2026
    assert nsrdb["api_parameter_names"] == "2026"
    assert nsrdb["fetch_grain"] == "annual"
    assert "full annual dataset (2026)" in nsrdb["disclosure"]
    
    # NASA POWER Contract: requests exactly single day 20261108
    nasa = result["sources"]["nasa_power"]
    assert nasa["start_date"] == "20261108"
    assert nasa["end_date"] == "20261108"
    assert nasa["fetch_grain"] == "daily_24h"
    
    # EIA Contract: requests prior completed month 2026-10
    eia = result["sources"]["eia"]
    assert eia["start_period"] == "2026-10"
    assert eia["end_period"] == "2026-10"
    assert eia["fetch_grain"] == "monthly_summary"
    
    # PVDAQ Contract: partition keys
    pvdaq = result["sources"]["pvdaq"]
    assert pvdaq["target_year"] == "2026"
    assert pvdaq["target_month"] == "11"
    assert pvdaq["target_day"] == "08"


def test_month_boundary_rollover():
    """Verify that a run on the 1st of a month processes the last day of the prior month."""
    # Firing at 06:00 AM IST on Dec 1, 2026 (00:30 UTC)
    event_time_utc = "2026-12-01T00:30:00Z"
    target_date = calculate_previous_completed_ist_date(event_time_utc)
    
    assert target_date == date(2026, 11, 30)
    
    payload = {"time": event_time_utc}
    res = derive_source_date_inputs(payload)
    assert res["run_date"] == "2026-11-30"
    assert res["sources"]["eia"]["start_period"] == "2026-10"


def test_year_boundary_rollover():
    """Verify that a run on Jan 1 processes Dec 31 of the previous year."""
    # Firing at 06:00 AM IST on Jan 1, 2027 (00:30 UTC)
    event_time_utc = "2027-01-01T00:30:00Z"
    target_date = calculate_previous_completed_ist_date(event_time_utc)
    
    assert target_date == date(2026, 12, 31)
    
    payload = {"time": event_time_utc}
    res = derive_source_date_inputs(payload)
    assert res["run_date"] == "2026-12-31"
    assert res["sources"]["nsrdb"]["target_year"] == 2026
    assert res["sources"]["nasa_power"]["start_date"] == "20261231"
    assert res["sources"]["eia"]["start_period"] == "2026-11"


def test_leap_year_handling():
    """Verify leap day Feb 29 is accurately captured."""
    # Firing at 06:00 AM IST on March 1, 2024 (00:30 UTC)
    event_time_utc = "2024-03-01T00:30:00Z"
    target_date = calculate_previous_completed_ist_date(event_time_utc)
    
    assert target_date == date(2024, 2, 29)


def test_explicit_run_date_override():
    """Verify explicit run_date override (canary/backfill) takes precedence over time."""
    payload = {
        "time": "2026-11-09T00:30:00Z",
        "run_date": "2023-06-15",
        "execution_mode": "canary",
        "target_site_id": "2105"
    }
    res = derive_source_date_inputs(payload)
    
    assert res["run_date"] == "2023-06-15"
    assert res["date_key"] == 20230615
    assert res["is_canary"] is True
    assert res["sources"]["nsrdb"]["target_year"] == 2023
    assert res["sources"]["nasa_power"]["start_date"] == "20230615"
    assert res["sources"]["eia"]["start_period"] == "2023-05"
