"""Unit tests for config_validator lambda handler."""
import pytest
from ingestion.config_validator.lambda_handler import handler


def test_config_validator_scheduled_event():
    """EventBridge scheduled event with UTC time maps to previous completed IST date."""
    event = {
        "version": "0",
        "id": "scheduled-event-123",
        "detail-type": "Scheduled Event",
        "source": "aws.events",
        "time": "2026-11-09T00:30:00Z"
    }
    result = handler(event, None)
    
    assert result["run_date"] == "2026-11-08"
    assert result["date_key"] == 20261108
    assert result["execution_mode"] == "standard"
    assert result["timezone"] == "Asia/Kolkata"
    assert result["run_id"].startswith("run-")
    assert "sources" in result
    assert result["sources"]["nsrdb"]["target_year"] == 2026
    assert result["sources"]["nasa_power"]["start_date"] == "20261108"
    assert result["sources"]["eia"]["start_period"] == "2026-10"
    assert result["sources"]["pvdaq"]["target_year"] == "2026"


def test_config_validator_explicit_run_date():
    """Explicit run_date overrides scheduled event time."""
    event = {
        "time": "2026-11-09T00:30:00Z",
        "run_date": "2023-06-15",
        "execution_mode": "canary",
        "target_site_id": "2105",
        "run_id": "custom-run-001"
    }
    result = handler(event, None)
    
    assert result["run_date"] == "2023-06-15"
    assert result["date_key"] == 20230615
    assert result["execution_mode"] == "canary"
    assert result["target_site_id"] == "2105"
    assert result["run_id"] == "custom-run-001"
    assert result["sources"]["nsrdb"]["target_year"] == 2023
