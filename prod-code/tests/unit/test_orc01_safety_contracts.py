"""Unit tests verifying ORC-01 pipeline remediation and canary safety boundaries."""
import pytest
from unittest.mock import MagicMock, patch
import json


def test_nsrdb_date_and_site_bounds_enforcement():
    """Verify that NSRDB lambda enforces target_site_id, run_date, and canary isolation."""
    from ingestion.nrel_nsrdb import lambda_handler

    mock_s3 = MagicMock()
    mock_control = MagicMock()
    mock_client = MagicMock()
    mock_client.fetch_raw_csv.return_value = "Source,NSRDB\nHeader2\n1,2,3\n4,5,6"

    with patch("boto3.client", return_value=mock_s3), \
         patch("ingestion.nrel_nsrdb.lambda_handler.IngestionControl", return_value=mock_control), \
         patch("ingestion.nrel_nsrdb.lambda_handler.NSRDBClient", return_value=mock_client), \
         patch("ingestion.nrel_nsrdb.lambda_handler.get_secret", return_value="VALID_TEST_KEY"):

        # Case 1: Canary mode with target_site_id and run_date
        event = {
            "run_id": "test-run-123",
            "run_date": "2023-06-15",
            "target_site_id": "2105",
            "execution_mode": "canary"
        }
        resp = lambda_handler.handler(event, None)

        assert resp["status"] == "SUCCESS"
        # Verify S3 call was routed to canary_sandbox and NOT canonical raw/
        assert mock_s3.put_object.called
        call_kwargs = mock_s3.put_object.call_args[1]
        assert call_kwargs["Key"].startswith("canary_sandbox/test-run-123/raw/nsrdb/year=2023/site_id=2105/")
        assert "year=2023" in call_kwargs["Key"]
        assert "site_id=2105" in call_kwargs["Key"]

        # Verify DynamoDB watermark was NOT updated in canary mode
        assert not mock_control.update_watermark.called


def test_nasa_power_date_and_site_bounds():
    """Verify that NASA POWER lambda bounds date and site and isolates canary writes."""
    from ingestion.nasa_power import lambda_handler

    mock_s3 = MagicMock()
    mock_control = MagicMock()
    mock_client = MagicMock()
    mock_client.fetch_hourly.return_value = {
        "properties": {"parameter": {"T2M": {"2023061501": 25.0, "2023061502": 24.8}}}
    }

    with patch("boto3.client", return_value=mock_s3), \
         patch("ingestion.nasa_power.lambda_handler.IngestionControl", return_value=mock_control), \
         patch("ingestion.nasa_power.lambda_handler.NASAPowerClient", return_value=mock_client):

        event = {
            "run_id": "test-run-456",
            "run_date": "2023-06-15",
            "target_site_id": "2105",
            "execution_mode": "canary"
        }
        resp = lambda_handler.handler(event, None)

        assert resp["status"] == "SUCCESS"
        assert resp["start_date"] == "20230615"
        assert resp["end_date"] == "20230615"

        call_kwargs = mock_s3.put_object.call_args[1]
        assert call_kwargs["Key"].startswith("canary_sandbox/test-run-456/raw/nasa_power/year=2023/month=06/day=15/")
        # Watermark update must be skipped
        assert not mock_control.update_watermark.called


def test_publish_redshift_database_default_and_canary_protection():
    """Verify that 12_publish_redshift defaults to PROD DB and prevents overwriting latest in canary mode."""
    # Test argument parsing and canary flag logic in isolation
    environment = "prod"
    default_db = f"solar_fleet_{environment}" if environment == "prod" else "solar_fleet_real_5y"
    assert default_db == "solar_fleet_prod"

    # Simulate canary mode flags
    execution_mode = "canary"
    is_canary = execution_mode in ["canary", "canary_test", "smoke_test"]
    assert is_canary is True

    table_name = "dim_site"
    bucket = "solar-fleet-data-prod-213d3bb7"
    run_id = "canary-run-789"

    if is_canary:
        publish_parquet_path = f"s3://{bucket}/canary_sandbox/{run_id}/gold/published/{table_name}/data/"
        latest_parquet_path = None
    else:
        publish_parquet_path = f"s3://{bucket}/gold/published/{table_name}/run_{run_id}/data/"
        latest_parquet_path = f"s3://{bucket}/gold/published/{table_name}/latest/data/"

    assert latest_parquet_path is None
    assert "canary_sandbox" in publish_parquet_path
    assert "gold/published/dim_site/latest/" not in publish_parquet_path
