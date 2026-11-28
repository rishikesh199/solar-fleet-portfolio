"""Lambda handler for NSRDB solar radiation ingestion."""
import json
import logging
import os
import uuid
from datetime import datetime, timezone
from typing import Dict, Any, List

import boto3
from glue.utils.secrets import get_secret, is_placeholder_secret, redact_sensitive_text
from glue.utils.control_table import IngestionControl
from glue.utils.locations import FLEET_SITE_REGISTRY
from ingestion.nrel_nsrdb.nsrdb_client import NSRDBClient

logger = logging.getLogger(__name__)
logger.setLevel(logging.INFO)

# Representative fleet site locations derived from canonical registry
DEFAULT_FLEET_SITES = [
    {"site_id": s["site_id"], "site_name": s["site_name"], "latitude": s["latitude"], "longitude": s["longitude"]}
    for s in FLEET_SITE_REGISTRY.values()
]


def handler(event: Dict[str, Any], context: Any) -> Dict[str, Any]:
    """
    AWS Lambda entrypoint for NSRDB irradiance ingestion.
    """
    run_id = event.get("run_id", str(uuid.uuid4()))
    logger.info(f"Starting NSRDB ingestion lambda. Run ID: {run_id}")

    control_table_name = os.environ.get("CONTROL_TABLE_NAME", "solar-fleet-ingestion-control-dev")
    bucket_name = os.environ.get("DATA_LAKE_BUCKET", "solar-fleet-data-dev-dce2bda6")
    env = os.environ.get("ENVIRONMENT", "dev").strip().lower()
    secret_name = os.environ.get("NREL_SECRET_NAME", f"solar-fleet/nrel-api-key-{env}")

    s3_client = boto3.client("s3")
    control = IngestionControl(control_table_name)
    api_key = ""
    email = ""

    try:
        # 1. Retrieve API Key (fail-closed in PROD)
        is_prod = (env == "prod")
        secret = get_secret(secret_name, fail_closed=is_prod)
        api_key = secret.get("api_key", "") if isinstance(secret, dict) else (secret or "")

        if is_placeholder_secret(api_key):
            if is_prod:
                raise RuntimeError(f"NREL NSRDB secret '{secret_name}' is missing or unconfigured placeholder in PROD.")
            logger.warning("NSRDB API key is placeholder/unconfigured in non-prod. Skipping live download.")
            return {
                "statusCode": 200,
                "status": "SUCCESS",
                "run_id": run_id,
                "records_ingested": 0,
                "uploaded_files": [],
                "message": "NSRDB skipped (placeholder API key in dev environment)"
            }

        # 2. Determine target year / timeframe and execution bounds
        execution_mode = event.get("execution_mode", "standard")
        is_canary = event.get("is_canary", False) or execution_mode in ["canary", "canary_test", "smoke_test"]

        run_date = event.get("run_date")
        if run_date and len(str(run_date)) >= 4:
            try:
                target_year = int(str(run_date)[:4])
            except Exception:
                target_year = 2020
        else:
            watermark = control.get_watermark("nsrdb", "solar_weather")
            target_year = event.get("year", watermark.get("last_processed_year", 2020))
            target_year = int(target_year)

        leap_day = event.get("leap_day", False)
        is_patch = event.get("is_patch", False)
        update_watermark = event.get("update_watermark", False if is_patch or is_canary else True)

        secret_email = secret.get("email", "") if isinstance(secret, dict) else ""
        email = str(os.environ.get("NREL_API_EMAIL") or secret_email or "").strip()
        if is_prod and not email:
            raise RuntimeError("NREL_API_EMAIL (or secret['email']) must be configured in PROD.")
        client = NSRDBClient(api_key=api_key, email=email or None)

        uploaded_keys: List[str] = []
        total_records = 0

        # Filter sites if target_site_id specified
        target_site_id = event.get("target_site_id")
        sites = event.get("sites", DEFAULT_FLEET_SITES)
        if target_site_id:
            filtered = [s for s in sites if str(s.get("site_id")) == str(target_site_id)]
            sites = filtered if filtered else [{"site_id": str(target_site_id), "site_name": f"Site {target_site_id}", "latitude": 20.8, "longitude": -156.3}]

        for site in sites:
            site_id = str(site["site_id"])
            lat = float(site["latitude"])
            lon = float(site["longitude"])

            logger.info(f"Fetching NSRDB data for site {site_id} ({lat}, {lon}) for year {target_year} (leap_day={leap_day}, patch={is_patch}, canary={is_canary})")
            try:
                raw_csv = client.fetch_raw_csv(
                    latitude=lat,
                    longitude=lon,
                    year=target_year,
                    leap_day=leap_day
                )
                if not raw_csv or not raw_csv.strip():
                    logger.warning(f"No NSRDB data returned for site {site_id}")
                    continue

                lines = [line for line in raw_csv.strip().split("\n") if line.strip()]
                if len(lines) >= 3 and lines[0].startswith("Source,"):
                    clean_csv = "\n".join(lines[2:])
                    records_count = len(lines) - 3
                else:
                    clean_csv = raw_csv
                    records_count = max(0, len(lines) - 1)

                total_records += records_count

                # S3 landing path: canary sandbox, patch storage, or canonical raw storage
                if is_canary:
                    s3_key = f"canary_sandbox/{run_id}/raw/nsrdb/year={target_year}/site_id={site_id}/nsrdb_{site_id}_{target_year}.csv"
                elif is_patch:
                    patch_name = event.get("patch_name", "recovered")
                    s3_key = f"raw/nsrdb_patches/year={target_year}/site_id={site_id}/nsrdb_{site_id}_{target_year}_{patch_name}.csv"
                else:
                    s3_key = f"raw/nsrdb/year={target_year}/site_id={site_id}/nsrdb_{site_id}_{target_year}.csv"

                s3_client.put_object(
                    Bucket=bucket_name,
                    Key=s3_key,
                    Body=clean_csv.encode("utf-8"),
                    ContentType="text/csv",
                    Metadata={
                        "ingestion_run_id": run_id,
                        "site_id": site_id,
                        "year": str(target_year),
                        "record_count": str(records_count),
                        "leap_day": str(leap_day).lower(),
                        "source_provenance": "NREL_NSRDB_GOES_AGG_V4_0_0",
                        "is_patch": str(is_patch).lower(),
                        "is_canary": str(is_canary).lower()
                    }
                )
                uploaded_keys.append(s3_key)
                logger.info(f"Wrote {records_count} records to s3://{bucket_name}/{s3_key}")

            except Exception as site_err:
                safe_site_err = redact_sensitive_text(site_err, extra_secrets=(api_key, email))
                logger.error(f"Failed to ingest NSRDB for site {site_id}: {safe_site_err}")
                if event.get("strict_mode", False):
                    raise RuntimeError(f"Failed to ingest NSRDB for site {site_id}: {safe_site_err}") from None

        # 3. Update Watermark only if explicitly enabled and not in canary mode
        if update_watermark and not is_canary:
            watermark_val = f"{target_year}-12-31"
            control.update_watermark(
                source_name="nsrdb",
                dataset_name="solar_weather",
                watermark_date=watermark_val,
                status="SUCCESS" if uploaded_keys else "NO_DATA",
                records=total_records,
                run_id=run_id
            )
        else:
            logger.info("Preserving DynamoDB watermark untouched (canary/patch/recovery mode)")

        return {
            "statusCode": 200,
            "status": "SUCCESS",
            "run_id": run_id,
            "target_year": target_year,
            "records_ingested": total_records,
            "uploaded_files": uploaded_keys,
        }

    except Exception as e:
        safe_err = redact_sensitive_text(e, extra_secrets=(api_key, email))
        logger.error(f"NSRDB Ingestion Lambda failed: {safe_err}")
        try:
            control.record_run_end(
                source_name="nsrdb",
                dataset_name="solar_weather",
                status="FAILED",
                records=0,
                run_id=run_id
            )
        except Exception:
            pass
        raise RuntimeError(f"NSRDB Ingestion Lambda failed: {safe_err}") from None
