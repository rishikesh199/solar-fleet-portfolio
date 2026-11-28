"""Unit tests for Lambda ingestion handlers (DEF-07, DEF-08)."""
import os
import pytest
from unittest.mock import Mock, patch, MagicMock

from ingestion.nrel_nsrdb.lambda_handler import handler as nsrdb_handler
from ingestion.nasa_power.lambda_handler import handler as nasa_handler
from ingestion.eia.lambda_handler import handler as eia_handler
from ingestion.pvdaq.lambda_handler import handler as pvdaq_handler


@pytest.fixture(autouse=True)
def set_env(monkeypatch):
    monkeypatch.setenv("CONTROL_TABLE_NAME", "custom-control-table-test")
    monkeypatch.setenv("DATA_LAKE_BUCKET", "test-solar-data-lake")
    monkeypatch.setenv("AWS_DEFAULT_REGION", "us-east-1")


def test_nsrdb_lambda_handler(monkeypatch):
    """Test NSRDB lambda fetches data, writes to S3 raw, and updates control watermark."""
    mock_s3 = MagicMock()
    monkeypatch.setattr("boto3.client", Mock(return_value=mock_s3))

    mock_control = MagicMock()
    mock_control.get_watermark.return_value = {"watermark_date": "2022-12-31", "last_processed_year": 2022}
    monkeypatch.setattr("ingestion.nrel_nsrdb.lambda_handler.IngestionControl", Mock(return_value=mock_control))

    monkeypatch.setattr("ingestion.nrel_nsrdb.lambda_handler.get_secret", Mock(return_value="test-api-key"))

    mock_client = MagicMock()
    mock_client.fetch_raw_csv.return_value = "Source,Location ID,City,State,Country,Latitude,Longitude,Time Zone,Elevation\nNSRDB,12345,Golden,CO,USA,39.74,-105.18,-7,1600\nYear,GHI\n2022,400\n"
    monkeypatch.setattr("ingestion.nrel_nsrdb.lambda_handler.NSRDBClient", Mock(return_value=mock_client))

    event = {
        "year": 2022,
        "sites": [{"site_id": "10", "latitude": 39.74, "longitude": -105.18}]
    }
    result = nsrdb_handler(event, None)

    assert result["statusCode"] == 200
    assert result["status"] == "SUCCESS"
    assert result["records_ingested"] == 1
    assert len(result["uploaded_files"]) == 1
    assert "raw/nsrdb/year=2022/site_id=10/nsrdb_10_2022.csv" in result["uploaded_files"][0]

    # Verify S3 put_object called
    mock_s3.put_object.assert_called_once()
    call_args = mock_s3.put_object.call_args[1]
    assert call_args["Bucket"] == "test-solar-data-lake"
    assert call_args["ContentType"] == "text/csv"

    # Verify control table updated
    mock_control.update_watermark.assert_called_once()
    cw_args = mock_control.update_watermark.call_args[1]
    assert cw_args["source_name"] == "nsrdb"
    assert cw_args["status"] == "SUCCESS"


def test_nasa_power_lambda_handler(monkeypatch):
    """Test NASA POWER lambda fetches data, writes to S3 raw, and updates control watermark."""
    mock_s3 = MagicMock()
    monkeypatch.setattr("boto3.client", Mock(return_value=mock_s3))

    mock_control = MagicMock()
    mock_control.get_watermark.return_value = {"watermark_date": "2023-01-01"}
    monkeypatch.setattr("ingestion.nasa_power.lambda_handler.IngestionControl", Mock(return_value=mock_control))

    mock_client = MagicMock()
    mock_client.fetch_hourly.return_value = {
        "properties": {"parameter": {"T2M": {"2023010100": 1.2, "2023010101": 2.3}}}
    }
    monkeypatch.setattr("ingestion.nasa_power.lambda_handler.NASAPowerClient", Mock(return_value=mock_client))

    event = {
        "start_date": "20230101",
        "end_date": "20230101",
        "sites": [{"site_id": "10", "latitude": 39.74, "longitude": -105.18}]
    }
    result = nasa_handler(event, None)

    assert result["statusCode"] == 200
    assert result["status"] == "SUCCESS"
    assert result["records_ingested"] == 2
    assert len(result["uploaded_files"]) == 1
    assert "raw/nasa_power/year=2023/month=01/day=01" in result["uploaded_files"][0]

    mock_s3.put_object.assert_called_once()
    mock_control.update_watermark.assert_called_once()


def test_eia_lambda_handler(monkeypatch):
    """Test EIA lambda fetches operational solar data, writes to S3 raw, and updates watermark."""
    mock_s3 = MagicMock()
    monkeypatch.setattr("boto3.client", Mock(return_value=mock_s3))

    mock_control = MagicMock()
    mock_control.get_watermark.return_value = {"watermark_date": "2023-01"}
    monkeypatch.setattr("ingestion.eia.lambda_handler.IngestionControl", Mock(return_value=mock_control))
    monkeypatch.setattr("ingestion.eia.lambda_handler.get_secret", Mock(return_value="test-eia-key"))

    mock_client = MagicMock()
    mock_client.fetch_solar_generation.return_value = [
        {"period": "2023-01", "location": "CA", "generation": 1500.0, "fueltypeid": "SUN"}
    ]
    monkeypatch.setattr("ingestion.eia.lambda_handler.EIAClient", Mock(return_value=mock_client))

    event = {"start_period": "2023-01", "end_period": "2023-01"}
    result = eia_handler(event, None)

    assert result["statusCode"] == 200
    assert result["status"] == "SUCCESS"
    assert result["records_ingested"] == 1
    assert len(result["uploaded_files"]) == 1
    assert "raw/eia/year=2023/month=01/eia_solar_2023_01.json" in result["uploaded_files"][0]

    mock_s3.put_object.assert_called_once()
    mock_control.update_watermark.assert_called_once()


def test_eia_lambda_handler_nested_contract(monkeypatch):
    """Test EIA lambda extracts periods from sources.eia contract dictionary."""
    mock_s3 = MagicMock()
    monkeypatch.setattr("boto3.client", Mock(return_value=mock_s3))

    mock_control = MagicMock()
    monkeypatch.setattr("ingestion.eia.lambda_handler.IngestionControl", Mock(return_value=mock_control))
    monkeypatch.setattr("ingestion.eia.lambda_handler.get_secret", Mock(return_value="valid-eia-key"))

    mock_client = MagicMock()
    mock_client.fetch_solar_generation.return_value = [
        {"period": "2026-10", "location": "CA", "generation": 1200.0, "fueltypeid": "SUN"}
    ]
    monkeypatch.setattr("ingestion.eia.lambda_handler.EIAClient", Mock(return_value=mock_client))

    event = {
        "run_id": "test-run-123",
        "run_date": "2026-11-08",
        "sources": {
            "eia": {
                "start_period": "2026-10",
                "end_period": "2026-10"
            }
        }
    }
    result = eia_handler(event, None)

    assert result["statusCode"] == 200
    assert result["start_period"] == "2026-10"
    assert result["end_period"] == "2026-10"
    mock_client.fetch_solar_generation.assert_called_once_with(start_period="2026-10", end_period="2026-10")


def test_eia_lambda_handler_run_date_fallback(monkeypatch):
    """Test EIA lambda derives prior completed month when only run_date is provided."""
    mock_s3 = MagicMock()
    monkeypatch.setattr("boto3.client", Mock(return_value=mock_s3))

    mock_control = MagicMock()
    monkeypatch.setattr("ingestion.eia.lambda_handler.IngestionControl", Mock(return_value=mock_control))
    monkeypatch.setattr("ingestion.eia.lambda_handler.get_secret", Mock(return_value="valid-eia-key"))

    mock_client = MagicMock()
    mock_client.fetch_solar_generation.return_value = []
    monkeypatch.setattr("ingestion.eia.lambda_handler.EIAClient", Mock(return_value=mock_client))

    # November 8, 2026 should derive prior completed month 2026-10
    event = {"run_date": "2026-11-08"}
    result = eia_handler(event, None)

    assert result["statusCode"] == 200
    assert result["start_period"] == "2026-10"
    assert result["end_period"] == "2026-10"
    mock_client.fetch_solar_generation.assert_called_once_with(start_period="2026-10", end_period="2026-10")
    # Empty response must not invoke S3 write
    mock_s3.put_object.assert_not_called()
    # Watermark status should be NO_DATA
    wm_call = mock_control.update_watermark.call_args[1]
    assert wm_call["status"] == "NO_DATA"


def test_pvdaq_lambda_handler(monkeypatch):
    """Test PVDAQ lambda retrieves telemetry partitions via OEDI client and records commit state."""
    mock_s3 = MagicMock()
    monkeypatch.setattr("boto3.client", Mock(return_value=mock_s3))

    mock_control = MagicMock()
    mock_control.is_partition_changed.return_value = True
    monkeypatch.setattr("ingestion.pvdaq.lambda_handler.IngestionControl", Mock(return_value=mock_control))

    mock_client = MagicMock()
    mock_client.get_metric_definitions.return_value = [{"metric_id": "ac_power", "units": "W"}]
    mock_client.get_systems_metadata.return_value = [{"system_id": "10", "site_name": "RSF"}]
    mock_client.get_system_partitions.return_value = [
        {"partition_key": "pvdaq/system_id=10/2023_01.csv", "size_bytes": 1024, "etag": "abc123etag", "last_modified": "2023-01-01T00:00:00Z"}
    ]
    monkeypatch.setattr("ingestion.pvdaq.lambda_handler.OEDIPVDAQClient", Mock(return_value=mock_client))

    event = {
        "systems": ["10"],
        "sync_metadata": True
    }
    result = pvdaq_handler(event, None)

    assert result["statusCode"] == 200
    assert result["status"] == "SUCCESS"
    assert result["partitions_discovered"] == 1
    assert result["partitions_committed"] == 1
    assert result["partitions_failed"] == 0

    # Verify S3 copy_object called from oedi-data-lake
    mock_s3.copy_object.assert_called_once()
    copy_kwargs = mock_s3.copy_object.call_args[1]
    assert copy_kwargs["CopySource"] == {"Bucket": "oedi-data-lake", "Key": "pvdaq/system_id=10/2023_01.csv"}
    assert copy_kwargs["Bucket"] == "test-solar-data-lake"

    # Verify partition was committed
    mock_control.commit_partition.assert_called_once()
    mock_control.update_watermark.assert_called_once()


def test_pvdaq_lambda_handler_failure_does_not_advance_checkpoint(monkeypatch):
    """Verify that if partition transfer fails, checkpoint is NOT committed."""
    mock_s3 = MagicMock()
    mock_s3.copy_object.side_effect = RuntimeError("S3 Network Timeout")
    monkeypatch.setattr("boto3.client", Mock(return_value=mock_s3))

    mock_control = MagicMock()
    mock_control.is_partition_changed.return_value = True
    monkeypatch.setattr("ingestion.pvdaq.lambda_handler.IngestionControl", Mock(return_value=mock_control))

    mock_client = MagicMock()
    mock_client.get_metric_definitions.return_value = []
    mock_client.get_systems_metadata.return_value = []
    mock_client.get_system_partitions.return_value = [
        {"partition_key": "pvdaq/system_id=10/err.csv", "size_bytes": 100, "etag": "e", "last_modified": "2023-01-01"}
    ]
    monkeypatch.setattr("ingestion.pvdaq.lambda_handler.OEDIPVDAQClient", Mock(return_value=mock_client))

    event = {"systems": ["10"], "sync_metadata": False}
    result = pvdaq_handler(event, None)

    assert result["status"] == "PARTIAL_FAILURE"
    assert result["partitions_failed"] == 1
    assert result["partitions_committed"] == 0

    # Ensure commit_partition and update_watermark were NOT called
    mock_control.commit_partition.assert_not_called()
    mock_control.update_watermark.assert_not_called()
    mock_control.fail_partition.assert_called_once()


def test_control_table_name_from_env(monkeypatch):
    """Verify that IngestionControl is initialized with os.environ['CONTROL_TABLE_NAME'] (DEF-08)."""
    monkeypatch.setenv("CONTROL_TABLE_NAME", "my-env-control-table")
    monkeypatch.setattr("boto3.client", Mock())
    monkeypatch.setattr("ingestion.eia.lambda_handler.get_secret", Mock(return_value="k"))
    
    control_init_mock = MagicMock()
    monkeypatch.setattr("ingestion.eia.lambda_handler.IngestionControl", control_init_mock)

    mock_client = MagicMock()
    mock_client.fetch_solar_generation.return_value = []
    monkeypatch.setattr("ingestion.eia.lambda_handler.EIAClient", Mock(return_value=mock_client))

    eia_handler({}, None)
    control_init_mock.assert_called_with("my-env-control-table")
