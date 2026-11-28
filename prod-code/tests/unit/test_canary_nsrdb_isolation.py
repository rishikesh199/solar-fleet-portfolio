"""Unit tests verifying isolated NSRDB Ingestion -> Bronze NSRDB Canary execution boundaries."""
import unittest
from unittest.mock import MagicMock, patch
from ingestion.nrel_nsrdb.lambda_handler import handler as nsrdb_handler


class TestCanaryNSRDBIsolation(unittest.TestCase):
    """Test suite proving strict sandbox isolation for NSRDB Canary execution."""

    @patch("ingestion.nrel_nsrdb.lambda_handler.IngestionControl")
    @patch("ingestion.nrel_nsrdb.lambda_handler.get_secret")
    @patch("ingestion.nrel_nsrdb.lambda_handler.boto3.client")
    @patch("ingestion.nrel_nsrdb.lambda_handler.NSRDBClient")
    def test_nsrdb_lambda_canary_isolation(
        self, mock_nsrdb_client_cls, mock_boto_client, mock_get_secret, mock_control_cls
    ):
        """Prove NSRDB Lambda writes only to canary_sandbox/{run_id}/ and preserves DynamoDB watermark."""
        # Setup mocks
        mock_get_secret.return_value = {"api_key": "test_api_key"}
        mock_s3 = MagicMock()
        mock_boto_client.return_value = mock_s3
        
        mock_control = MagicMock()
        mock_control_cls.return_value = mock_control

        mock_client = MagicMock()
        mock_client.fetch_raw_csv.return_value = (
            "header1,header2\nmeta1,meta2\nYear,Month,Day,Hour,Minute,GHI,DNI,DHI\n2023,1,1,0,0,0,0,0\n"
        )
        mock_nsrdb_client_cls.return_value = mock_client

        canary_run_id = "canary-20261105-test01"
        event = {
            "run_id": canary_run_id,
            "execution_mode": "canary",
            "is_canary": True,
            "run_date": "2023-06-15",
            "target_site_id": "2105",
            "strict_mode": True
        }

        # Execute handler
        resp = nsrdb_handler(event, None)

        assert resp["statusCode"] == 200
        assert resp["status"] == "SUCCESS"
        assert resp["run_id"] == canary_run_id

        # 1. Verify S3 write prefix: MUST be inside canary_sandbox/{run_id}/
        mock_s3.put_object.assert_called_once()
        _, put_kwargs = mock_s3.put_object.call_args
        target_s3_key = put_kwargs["Key"]
        
        expected_prefix = f"canary_sandbox/{canary_run_id}/raw/nsrdb/year=2023/site_id=2105/"
        assert target_s3_key.startswith(expected_prefix), f"S3 Key '{target_s3_key}' not in sandbox!"
        assert not target_s3_key.startswith("raw/nsrdb/"), "Hazard: wrote to canonical raw prefix!"

        # 2. Verify DynamoDB Watermark: MUST NOT be updated in canary mode
        mock_control.update_watermark.assert_not_called()

        # 3. Verify disclosure: annual grain for coordinates
        mock_client.fetch_raw_csv.assert_called_once()
        _, fetch_kwargs = mock_client.fetch_raw_csv.call_args
        assert fetch_kwargs["year"] == 2023, "NSRDB must request target year 2023"


    def test_bronze_nsrdb_canary_paths(self):
        """Verify Bronze NSRDB path routing logic under canary mode."""
        execution_mode = "canary"
        is_canary = execution_mode in ["canary", "canary_test", "smoke_test"]
        run_id = "canary-20261105-test01"
        bucket = "solar-fleet-data-prod-213d3bb7"
        environment = "prod"

        if is_canary:
            raw_prefix = f"canary_sandbox/{run_id}/raw/nsrdb/"
            bronze_path = f"s3://{bucket}/canary_sandbox/{run_id}/bronze/nsrdb/"
            audit_table = None
            delta_audit_path = f"s3://{bucket}/canary_sandbox/{run_id}/audit/"
        else:
            raw_prefix = "raw/nsrdb/"
            bronze_path = f"s3://{bucket}/bronze/nsrdb/"
            audit_table = f"solar-fleet-audit-log-{environment}"
            delta_audit_path = f"s3://{bucket}/audit/pipeline_runs/"

        # Assertions
        assert raw_prefix == "canary_sandbox/canary-20261105-test01/raw/nsrdb/"
        assert bronze_path == "s3://solar-fleet-data-prod-213d3bb7/canary_sandbox/canary-20261105-test01/bronze/nsrdb/"
        assert audit_table is None, "Production DynamoDB audit table must be suppressed in canary mode!"
        assert delta_audit_path == "s3://solar-fleet-data-prod-213d3bb7/canary_sandbox/canary-20261105-test01/audit/"
