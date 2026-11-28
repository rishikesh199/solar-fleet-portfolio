"""Lambda handler for US EIA v2 solar generation ingestion."""
import json
import logging
import os
import uuid
from datetime import datetime, timezone
from typing import Dict, Any, List

import boto3
from glue.utils.secrets import get_secret, is_placeholder_secret, redact_sensitive_text
from glue.utils.control_table import IngestionControl
from ingestion.eia.eia_client import EIAClient

logger = logging.getLogger(__name__)
logger.setLevel(logging.INFO)


def handler(event: Dict[str, Any], context: Any) -> Dict[str, Any]:
    """
    AWS Lambda entrypoint for US EIA v2 operational solar generation ingestion.
    """
    run_id = event.get("run_id", str(uuid.uuid4()))
    logger.info(f"Starting EIA ingestion lambda. Run ID: {run_id}")

    control_table_name = os.environ.get("CONTROL_TABLE_NAME", "solar-fleet-ingestion-control-dev")
    bucket_name = os.environ.get("DATA_LAKE_BUCKET", "solar-fleet-data-dev-dce2bda6")
    env = os.environ.get("ENVIRONMENT", "dev").strip().lower()
    secret_name = os.environ.get("EIA_SECRET_NAME", f"solar-fleet/eia-api-key-{env}")

    s3_client = boto3.client("s3")
    control = IngestionControl(control_table_name)
    api_key = ""

    try:
        # 1. Retrieve Secret (fail-closed in PROD)
        is_prod = (env == "prod")
        secret = get_secret(secret_name, fail_closed=is_prod)
        api_key = secret.get("api_key", "") if isinstance(secret, dict) else (secret or "")

        if is_placeholder_secret(api_key):
            if is_prod:
                raise RuntimeError(f"EIA API key secret '{secret_name}' is missing or unconfigured placeholder in PROD.")
            logger.warning("EIA API key is placeholder/unconfigured in non-prod. Skipping live download.")
            return {
                "statusCode": 200,
                "status": "SUCCESS",
                "run_id": run_id,
                "records_ingested": 0,
                "uploaded_files": [],
                "message": "EIA skipped (placeholder API key in dev environment)"
            }

        # 2. Determine target accounting periods
        eia_cfg = event.get("sources", {}).get("eia", {}) if isinstance(event.get("sources"), dict) else {}
        
        raw_start = event.get("start_period") or eia_cfg.get("start_period")
        raw_end = event.get("end_period") or eia_cfg.get("end_period")
        
        # Derive prior completed month from run_date if periods not directly specified
        run_date_val = event.get("run_date") or eia_cfg.get("run_date")
        if (not raw_start or not raw_end) and run_date_val:
            try:
                from glue.utils.date_normalization import calculate_prior_completed_month
                import dateutil.parser
                if "-" in str(run_date_val):
                    target_dt = dateutil.parser.parse(str(run_date_val)).date()
                else:
                    target_dt = datetime.strptime(str(run_date_val), "%Y%m%d").date()
                prior_month = calculate_prior_completed_month(target_dt)
                if not raw_start:
                    raw_start = prior_month
                if not raw_end:
                    raw_end = prior_month
            except Exception as parse_err:
                logger.warning(f"Failed to derive prior month from run_date {run_date_val}: {parse_err}")

        if not raw_start:
            watermark = control.get_watermark("eia", "electricity_data")
            raw_start = watermark.get("watermark_date")

        if raw_start and len(raw_start) >= 7 and "-" in raw_start and not str(raw_start).startswith("1970"):
            start_period = str(raw_start)[:7]
        else:
            start_period = "2024-01"

        if raw_end and len(raw_end) >= 7 and "-" in raw_end:
            end_period = str(raw_end)[:7]
        else:
            end_period = start_period

        client = EIAClient(api_key=api_key)
        logger.info(f"Querying EIA v2 solar generation from {start_period} to {end_period}...")

        records = client.fetch_solar_generation(start_period=start_period, end_period=end_period)
        record_count = len(records)
        logger.info(f"Retrieved {record_count} EIA solar generation records.")

        uploaded_keys: List[str] = []
        if records:
            # Group by year-month for clean partitioning
            by_period: Dict[str, List[Dict[str, Any]]] = {}
            for rec in records:
                p = rec.get("period", end_period)
                by_period.setdefault(p, []).append(rec)

            for period_str, p_records in by_period.items():
                parts = period_str.split("-")
                year = parts[0]
                month = parts[1] if len(parts) > 1 else "01"

                s3_key = f"raw/eia/year={year}/month={month}/eia_solar_{year}_{month}.json"
                payload = json.dumps({"response": {"total": len(p_records), "data": p_records}}, indent=2)

                s3_client.put_object(
                    Bucket=bucket_name,
                    Key=s3_key,
                    Body=payload.encode("utf-8"),
                    ContentType="application/json",
                    Metadata={
                        "ingestion_run_id": run_id,
                        "period": period_str,
                        "record_count": str(len(p_records)),
                    }
                )
                uploaded_keys.append(s3_key)
                logger.info(f"Wrote {len(p_records)} records to s3://{bucket_name}/{s3_key}")

        # 3. Update Watermark
        control.update_watermark(
            source_name="eia",
            dataset_name="electricity_data",
            watermark_date=end_period,
            status="SUCCESS" if uploaded_keys else "NO_DATA",
            records=record_count,
            run_id=run_id
        )

        return {
            "statusCode": 200,
            "status": "SUCCESS",
            "run_id": run_id,
            "start_period": start_period,
            "end_period": end_period,
            "records_ingested": record_count,
            "uploaded_files": uploaded_keys,
        }

    except Exception as e:
        safe_err = redact_sensitive_text(e, extra_secrets=(api_key,))
        logger.error(f"EIA Ingestion Lambda failed: {safe_err}")
        try:
            control.record_run_end(
                source_name="eia",
                dataset_name="electricity_data",
                status="FAILED",
                records=0,
                run_id=run_id
            )
        except Exception:
            pass
        raise RuntimeError(f"EIA Ingestion Lambda failed: {safe_err}") from None
