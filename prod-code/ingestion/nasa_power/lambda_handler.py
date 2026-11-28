"""Lambda handler for NASA POWER meteorology ingestion."""
import json
import logging
import os
import uuid
from datetime import datetime, timedelta, timezone
from typing import Dict, Any, List

import boto3
from glue.utils.control_table import IngestionControl
from glue.utils.locations import FLEET_SITE_REGISTRY
from ingestion.nasa_power.nasa_power_client import NASAPowerClient

logger = logging.getLogger(__name__)
logger.setLevel(logging.INFO)

# Representative fleet site locations derived from canonical registry
DEFAULT_FLEET_SITES = [
    {"site_id": s["site_id"], "site_name": s["site_name"], "latitude": s["latitude"], "longitude": s["longitude"]}
    for s in FLEET_SITE_REGISTRY.values()
]


def handler(event: Dict[str, Any], context: Any) -> Dict[str, Any]:
    """
    AWS Lambda entrypoint for NASA POWER hourly meteorology ingestion.
    """
    run_id = event.get("run_id", str(uuid.uuid4()))
    logger.info(f"Starting NASA POWER ingestion lambda. Run ID: {run_id}")

    control_table_name = os.environ.get("CONTROL_TABLE_NAME", "solar-fleet-ingestion-control-dev")
    bucket_name = os.environ.get("DATA_LAKE_BUCKET", "solar-fleet-data-dev")

    s3_client = boto3.client("s3")
    control = IngestionControl(control_table_name)

    try:
        # 1. Determine date range and execution bounds
        execution_mode = event.get("execution_mode", "standard")
        is_canary = event.get("is_canary", False) or execution_mode in ["canary", "canary_test", "smoke_test"]

        run_date = event.get("run_date")
        watermark = control.get_watermark("nasa_power", "meteorology")
        yesterday = (datetime.now(timezone.utc) - timedelta(days=1)).strftime("%Y%m%d")

        wm_date = str(watermark.get("watermark_date", "")).replace("-", "")[:8]
        if execution_mode == "incremental" and not event.get("start_date") and len(wm_date) == 8 and not wm_date.startswith("1970"):
            start_date = wm_date
            end_date = str(run_date).replace("-", "")[:8] if run_date and len(str(run_date).replace("-", "")) >= 8 else yesterday
        elif run_date and len(str(run_date).replace("-", "")) == 8:
            clean_date = str(run_date).replace("-", "")
            start_date = clean_date
            end_date = clean_date
        else:
            start_date = event.get("start_date", watermark.get("watermark_date", yesterday)).replace("-", "")
            end_date = event.get("end_date", yesterday).replace("-", "")

        target_site_id = event.get("target_site_id")
        sites = event.get("sites", DEFAULT_FLEET_SITES)
        if target_site_id:
            filtered = [s for s in sites if str(s.get("site_id")) == str(target_site_id)]
            sites = filtered if filtered else [{"site_id": str(target_site_id), "site_name": f"Site {target_site_id}", "latitude": 20.8, "longitude": -156.3}]

        client = NASAPowerClient()

        uploaded_keys: List[str] = []
        total_records = 0

        for site in sites:
            site_id = str(site["site_id"])
            lat = float(site["latitude"])
            lon = float(site["longitude"])

            logger.info(f"Fetching NASA POWER for site {site_id} ({lat}, {lon}) from {start_date} to {end_date} (canary={is_canary})")
            try:
                data = client.fetch_hourly(latitude=lat, longitude=lon, start_date=start_date, end_date=end_date)
                properties = data.get("properties", {})
                params = properties.get("parameter", {})

                # Count hourly records from the first parameter (e.g. T2M)
                record_count = len(next(iter(params.values()), {})) if params else 0
                total_records += record_count

                # S3 Landing path: canary sandbox or canonical raw
                year = start_date[:4]
                month = start_date[4:6]
                day = start_date[6:8]
                if is_canary:
                    s3_key = f"canary_sandbox/{run_id}/raw/nasa_power/year={year}/month={month}/day={day}/nasa_power_{site_id}_{start_date}_{end_date}.json"
                else:
                    s3_key = f"raw/nasa_power/year={year}/month={month}/day={day}/nasa_power_{site_id}_{start_date}_{end_date}.json"

                payload = json.dumps(data, indent=2)
                s3_client.put_object(
                    Bucket=bucket_name,
                    Key=s3_key,
                    Body=payload.encode("utf-8"),
                    ContentType="application/json",
                    Metadata={
                        "ingestion_run_id": run_id,
                        "site_id": site_id,
                        "start_date": start_date,
                        "end_date": end_date,
                        "record_count": str(record_count),
                        "is_canary": str(is_canary).lower()
                    }
                )
                uploaded_keys.append(s3_key)
                logger.info(f"Wrote {record_count} hourly records for site {site_id} to s3://{bucket_name}/{s3_key}")

            except Exception as site_err:
                logger.error(f"Failed to fetch NASA POWER for site {site_id}: {site_err}")
                if event.get("strict_mode", False):
                    raise

        # 2. Update Watermark (only if not canary mode)
        if not is_canary:
            formatted_end = f"{end_date[:4]}-{end_date[4:6]}-{end_date[6:8]}"
            control.update_watermark(
                source_name="nasa_power",
                dataset_name="meteorology",
                watermark_date=formatted_end,
                status="SUCCESS" if uploaded_keys else "NO_DATA",
                records=total_records,
                run_id=run_id
            )
        else:
            logger.info("Preserving DynamoDB watermark untouched (canary mode)")

        return {
            "statusCode": 200,
            "status": "SUCCESS",
            "run_id": run_id,
            "start_date": start_date,
            "end_date": end_date,
            "records_ingested": total_records,
            "uploaded_files": uploaded_keys,
        }

    except Exception as e:
        logger.error(f"NASA POWER Ingestion Lambda failed: {e}")
        try:
            control.record_run_end(
                source_name="nasa_power",
                dataset_name="meteorology",
                status="FAILED",
                records=0,
                run_id=run_id
            )
        except Exception:
            pass
        raise
