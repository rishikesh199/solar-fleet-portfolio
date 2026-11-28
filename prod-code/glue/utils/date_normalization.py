"""Timezone-aware date normalization and source contract derivation.

Ensures that scheduled pipelines triggered at 06:00 AM Asia/Kolkata (00:30 UTC)
process the previous completed IST calendar day, deriving deterministic,
source-specific date and accounting period parameters for NSRDB, NASA POWER,
EIA, and PVDAQ.
"""
from datetime import datetime, date, timedelta, timezone
from typing import Dict, Any, Optional, Union
import dateutil.parser
from dateutil.tz import gettz

# Standard Asia/Kolkata timezone (+05:30)
TZ_IST = gettz("Asia/Kolkata")
TZ_UTC = timezone.utc


def get_ist_datetime(dt_input: Union[str, datetime]) -> datetime:
    """Parse an ISO 8601 string or datetime and convert to Asia/Kolkata timezone."""
    if isinstance(dt_input, str):
        parsed = dateutil.parser.isoparse(dt_input)
    elif isinstance(dt_input, datetime):
        parsed = dt_input
    else:
        raise ValueError(f"Invalid datetime input type: {type(dt_input)}")

    if parsed.tzinfo is None:
        # Assume UTC if timezone-naive
        parsed = parsed.replace(tzinfo=TZ_UTC)

    return parsed.astimezone(TZ_IST)


def calculate_previous_completed_ist_date(event_time: Union[str, datetime]) -> date:
    """
    Calculate the previous completed calendar date in Asia/Kolkata (IST).
    
    For a run firing at 06:00:00 AM IST on 2026-11-09 (00:30:00 UTC),
    the previous completed calendar day in IST is 2026-11-08.
    """
    ist_dt = get_ist_datetime(event_time)
    # The previous completed calendar day is strictly (current IST date - 1 day)
    return ist_dt.date() - timedelta(days=1)


def calculate_prior_completed_month(target_date: date) -> str:
    """
    Calculate the prior completed calendar month in 'YYYY-MM' format.
    
    For target date in November 2026, returns '2026-10'.
    For target date in January 2026, returns '2025-12'.
    """
    first_of_month = target_date.replace(day=1)
    last_of_prev_month = first_of_month - timedelta(days=1)
    return last_of_prev_month.strftime("%Y-%m")


def derive_source_date_inputs(
    event_payload: Dict[str, Any],
    default_site_id: Optional[str] = None
) -> Dict[str, Any]:
    """
    Derive normalized, timezone-aware execution parameters and source contracts.
    
    Args:
        event_payload: Input event dictionary from EventBridge, Step Functions, or manual trigger.
        default_site_id: Optional site filter fallback.
        
    Returns:
        Structured dictionary containing root execution bounds and source-specific contracts.
    """
    execution_mode = event_payload.get("execution_mode", "standard").lower()
    is_canary = event_payload.get("is_canary", False) or execution_mode in ["canary", "canary_test", "smoke_test"]
    target_site_id = event_payload.get("target_site_id", default_site_id)
    run_id = event_payload.get("run_id")

    # 1. Determine Target Calendar Date
    # If run_date is explicitly passed (e.g. manual canary, patch, backfill), respect it.
    if event_payload.get("run_date"):
        raw_run_date = str(event_payload["run_date"]).strip()
        if len(raw_run_date) == 8 and raw_run_date.isdigit():
            target_date = datetime.strptime(raw_run_date, "%Y%m%d").date()
        else:
            target_date = dateutil.parser.parse(raw_run_date).date()
    elif event_payload.get("time"):
        # Scheduled EventBridge trigger containing 'time' (UTC ISO string)
        target_date = calculate_previous_completed_ist_date(event_payload["time"])
    else:
        # Fallback to current wall-clock time converted to IST
        target_date = calculate_previous_completed_ist_date(datetime.now(TZ_UTC))

    run_date_str = target_date.strftime("%Y-%m-%d")
    date_key_int = int(target_date.strftime("%Y%m%d"))
    target_year = target_date.year
    target_month_str = target_date.strftime("%Y-%m")
    prior_month_str = calculate_prior_completed_month(target_date)

    # 2. Source-Specific Contract Definitions
    
    # NSRDB Contract: PSM API requires year-level query
    nsrdb_contract = {
        "run_date": run_date_str,
        "target_year": target_year,
        "fetch_grain": "annual",
        "api_parameter_names": str(target_year),
        "target_site_id": target_site_id,
        "execution_mode": execution_mode,
        "is_canary": is_canary,
        "disclosure": f"NSRDB PSM API requests full annual dataset ({target_year}) for target coordinates.",
    }

    # NASA POWER Contract: Hourly point query for single calendar day
    clean_date_str = target_date.strftime("%Y%m%d")
    nasa_power_contract = {
        "run_date": run_date_str,
        "start_date": clean_date_str,
        "end_date": clean_date_str,
        "fetch_grain": "daily_24h",
        "target_site_id": target_site_id,
        "execution_mode": execution_mode,
        "is_canary": is_canary,
    }

    # EIA Contract: Monthly operational generation (prior completed month or specified)
    eia_contract = {
        "run_date": run_date_str,
        "target_period": prior_month_str,
        "start_period": prior_month_str,
        "end_period": prior_month_str,
        "fetch_grain": "monthly_summary",
        "execution_mode": execution_mode,
        "is_canary": is_canary,
    }

    # PVDAQ Contract: Telemetry month partition inventory
    pvdaq_contract = {
        "run_date": run_date_str,
        "target_year": str(target_year),
        "target_month": f"{target_date.month:02d}",
        "target_day": f"{target_date.day:02d}",
        "fetch_grain": "partition_sync",
        "execution_mode": execution_mode,
        "is_canary": is_canary,
    }

    return {
        "run_id": run_id,
        "execution_mode": execution_mode,
        "is_canary": is_canary,
        "target_site_id": target_site_id,
        "run_date": run_date_str,
        "date_key": date_key_int,
        "timezone": "Asia/Kolkata",
        "sources": {
            "nsrdb": nsrdb_contract,
            "nasa_power": nasa_power_contract,
            "eia": eia_contract,
            "pvdaq": pvdaq_contract,
        }
    }
