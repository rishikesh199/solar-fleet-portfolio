"""Lambda handler for validating pipeline configuration, deriving timezone-normalized execution dates,
and verifying annual NREL data availability safeguards.
"""
import logging
import os
import uuid
from datetime import datetime, timezone
from typing import Dict, Any

from ingestion.base_api_client import safe_https_get
from glue.utils.date_normalization import derive_source_date_inputs, TZ_UTC, TZ_IST, get_ist_datetime
from glue.utils.control_table import IngestionControl
from glue.utils.secrets import get_secret, is_placeholder_secret, redact_sensitive_text

logger = logging.getLogger(__name__)
logger.setLevel(logging.INFO)

ALLOWED_NREL_HOSTS = ("developer.nlr.gov", "developer.nrel.gov")
ALLOWED_NASA_HOSTS = ("power.larc.nasa.gov",)
ALLOWED_EIA_HOSTS = ("api.eia.gov",)


def check_nrel_year_availability(api_key: str, year: int, email: str = "") -> bool:
    """Check whether NREL NSRDB data is published and available for the target year without full download."""
    nrel_email = str(email or os.environ.get("NREL_API_EMAIL", "")).strip()
    if not nrel_email:
        logger.warning("NREL_API_EMAIL not configured; cannot check NREL year availability.")
        return False
    endpoint = "https://developer.nlr.gov/api/nsrdb/v2/solar/nsrdb-GOES-aggregated-v4-0-0-download.json"
    params = {
        "api_key": api_key,
        "wkt": "POINT(-105.1786 39.7408)",
        "names": str(year),
        "attributes": "ghi",
        "email": nrel_email,
        "interval": 60,
        "utc": "true"
    }
    try:
        resp = safe_https_get(
            endpoint,
            allowed_host_suffixes=ALLOWED_NREL_HOSTS,
            params=params,
            timeout=10,
            extra_secrets=(api_key, nrel_email),
        )
        if resp.status_code == 200:
            return True
        elif resp.status_code in [400, 404]:
            logger.info(f"NREL availability check returned {resp.status_code} for year {year}")
            return False
        else:
            logger.warning(f"Unexpected NREL status {resp.status_code} for year {year}")
            return False
    except Exception as e:
        safe_err = redact_sensitive_text(e, extra_secrets=(api_key, nrel_email))
        logger.warning(f"NREL reachability check exception for year {year}: {safe_err}")
        return False


def run_api_preflight(publish_sns: bool = True) -> Dict[str, Any]:
    """Run all 4 preflight API reachability checks without writing data or advancing watermarks."""
    import time
    import boto3
    from botocore import UNSIGNED
    from botocore.config import Config

    results = {}
    all_passed = True
    env = os.environ.get("ENVIRONMENT", "prod").strip().lower()
    is_prod = (env == "prod")

    # 1. NASA POWER API Reachability
    try:
        t0 = time.time()
        url = "https://power.larc.nasa.gov/api/temporal/hourly/point"
        params = {
            "parameters": "ALLSKY_SFC_SW_DWN",
            "community": "RE",
            "longitude": -105.18,
            "latitude": 39.74,
            "start": "20261101",
            "end": "20261101",
            "format": "JSON"
        }
        resp = safe_https_get(url, allowed_host_suffixes=ALLOWED_NASA_HOSTS, params=params, timeout=12)
        ms = int((time.time() - t0) * 1000)
        if resp.status_code == 200:
            results["NASA_POWER"] = {"passed": True, "details": f"HTTP 200 OK ({ms}ms) - NASA POWER endpoint healthy"}
        else:
            results["NASA_POWER"] = {"passed": False, "details": f"HTTP {resp.status_code} ({ms}ms)"}
            all_passed = False
    except Exception as e:
        results["NASA_POWER"] = {"passed": False, "details": redact_sensitive_text(e)}
        all_passed = False

    # 2. US EIA v2 API Reachability & Auth
    eia_api_key = ""
    try:
        t0 = time.time()
        url = "https://api.eia.gov/v2/electricity/electric-power-operational-data/data/"
        eia_secret_name = os.environ.get("EIA_SECRET_NAME", f"solar-fleet/eia-api-key-{env}")
        secret = get_secret(eia_secret_name, fail_closed=is_prod)
        eia_api_key = secret.get("api_key", "") if isinstance(secret, dict) else (secret or "")
        if is_placeholder_secret(eia_api_key):
            results["US_EIA_V2"] = {"passed": False, "details": f"Secret '{eia_secret_name}' missing or placeholder"}
            all_passed = False
        else:
            params = {
                "api_key": eia_api_key,
                "frequency": "monthly",
                "data[]": "generation",
                "facets[fueltypeid][]": "SUN",
                "start": "2024-01",
                "end": "2024-01",
                "length": 1
            }
            resp = safe_https_get(
                url,
                allowed_host_suffixes=ALLOWED_EIA_HOSTS,
                params=params,
                timeout=12,
                extra_secrets=(eia_api_key,),
            )
            ms = int((time.time() - t0) * 1000)
            if resp.status_code == 200:
                results["US_EIA_V2"] = {"passed": True, "details": f"HTTP 200 OK ({ms}ms) - EIA v2 authentication verified"}
            else:
                results["US_EIA_V2"] = {"passed": False, "details": f"HTTP {resp.status_code} ({ms}ms)"}
                all_passed = False
    except Exception as e:
        results["US_EIA_V2"] = {"passed": False, "details": redact_sensitive_text(e, extra_secrets=(eia_api_key,))}
        all_passed = False

    # 3. NREL PVDAQ / OEDI S3 Lake (Anonymous)
    try:
        t0 = time.time()
        s3_anon = boto3.client("s3", config=Config(signature_version=UNSIGNED))
        resp = s3_anon.list_objects_v2(Bucket="oedi-data-lake", Prefix="pvdaq/2020/", MaxKeys=2)
        ms = int((time.time() - t0) * 1000)
        count = len(resp.get("Contents", []))
        results["PVDAQ_OEDI"] = {"passed": True, "details": f"S3 ListObjectsV2 OK ({ms}ms) - OEDI lake accessible ({count} objects listed)"}
    except Exception as e:
        results["PVDAQ_OEDI"] = {"passed": False, "details": redact_sensitive_text(e)}
        all_passed = False

    # 4. NREL NSRDB PSM v4 API Reachability & Auth
    nrel_api_key = ""
    nrel_email = ""
    try:
        t0 = time.time()
        nrel_secret_name = os.environ.get("NREL_SECRET_NAME", f"solar-fleet/nrel-api-key-{env}")
        secret = get_secret(nrel_secret_name, fail_closed=is_prod)
        nrel_api_key = secret.get("api_key", "") if isinstance(secret, dict) else (secret or "")
        secret_email = secret.get("email", "") if isinstance(secret, dict) else ""
        nrel_email = str(os.environ.get("NREL_API_EMAIL") or secret_email or "").strip()
        if is_placeholder_secret(nrel_api_key) or not nrel_email:
            results["NREL_NSRDB"] = {"passed": False, "details": "NREL API key or NREL_API_EMAIL missing/placeholder"}
            all_passed = False
        else:
            endpoint = "https://developer.nlr.gov/api/nsrdb/v2/solar/nsrdb-GOES-aggregated-v4-0-0-download.json"
            params = {
                "api_key": nrel_api_key,
                "wkt": "POINT(-105.1786 39.7408)",
                "names": "2020",
                "attributes": "ghi",
                "email": nrel_email,
                "interval": 60,
                "utc": "true"
            }
            resp = safe_https_get(
                endpoint,
                allowed_host_suffixes=ALLOWED_NREL_HOSTS,
                params=params,
                timeout=12,
                extra_secrets=(nrel_api_key, nrel_email),
            )
            ms = int((time.time() - t0) * 1000)
            if resp.status_code == 200:
                results["NREL_NSRDB"] = {"passed": True, "details": f"HTTP 200 OK ({ms}ms) - NREL NSRDB authentication verified"}
            else:
                results["NREL_NSRDB"] = {"passed": False, "details": f"HTTP {resp.status_code} ({ms}ms)"}
                all_passed = False
    except Exception as e:
        results["NREL_NSRDB"] = {
            "passed": False,
            "details": redact_sensitive_text(e, extra_secrets=(nrel_api_key, nrel_email)),
        }
        all_passed = False

    overall_status = "ALL_PASSED" if all_passed else "DEGRADED"

    if publish_sns:
        topic_arn = os.environ.get("ALERTS_TOPIC_ARN") or os.environ.get("SNS_ALERTS_TOPIC_ARN")
        if not topic_arn:
            logger.warning("ALERTS_TOPIC_ARN is not configured; skipping SNS preflight publish.")
        else:
            try:
                sns_client = boto3.client("sns", region_name=os.environ.get("AWS_REGION", "us-east-1"))
                summary_msg = redact_sensitive_text(
                    f"API Preflight Verification ({env.upper()}): {overall_status}\n\n"
                    f"Checks:\n"
                    + "\n".join([f"- {k}: {'PASS' if v['passed'] else 'FAIL'} ({v['details']})" for k, v in results.items()])
                    + "\n\nPreflight guarantees: Non-mutating check, zero data written, no watermarks advanced.",
                    extra_secrets=(eia_api_key, nrel_api_key, nrel_email),
                )
                sns_client.publish(TopicArn=topic_arn, Subject=f"{env.upper()} API Preflight Check: {overall_status}", Message=summary_msg)
                logger.info("Published preflight summary to SNS topic.")
            except Exception as sns_err:
                logger.warning(f"Failed to publish to SNS: {redact_sensitive_text(sns_err)}")

    return {
        "workflow": "api_preflight",
        "status": overall_status,
        "all_passed": all_passed,
        "timestamp": datetime.now(TZ_UTC).isoformat(),
        "results": results
    }


def handler(event: Dict[str, Any], context: Any) -> Dict[str, Any]:
    """
    Normalize execution bounds from EventBridge scheduled event or manual payload.
    Supports standard daily execution, dedicated annual NSRDB preflight, and API reachability preflight.
    """
    run_id = event.get("run_id") or f"run-{uuid.uuid4().hex[:12]}"
    event_copy = dict(event)
    event_copy["run_id"] = run_id

    workflow = event.get("workflow", "daily")

    # 0. Dedicated API Preflight Branch (for Dec 30, 2026 scheduled run)
    if workflow == "api_preflight":
        logger.info(f"Executing API Preflight reachability verification for run_id={run_id}")
        publish_sns = event.get("publish_sns", True)
        return run_api_preflight(publish_sns=publish_sns)

    # 1. Dedicated Annual NSRDB Workflow Branch
    if workflow == "annual_nsrdb":
        logger.info(f"Executing Annual NSRDB configuration validation for run_id={run_id}")
        raw_time = event.get("time") or datetime.now(TZ_UTC).isoformat()
        ist_dt = get_ist_datetime(raw_time)

        # Target last completed calendar year in IST
        target_year = event.get("target_year")
        if not target_year:
            target_year = ist_dt.year - 1

        target_year = int(target_year)
        run_date = f"{target_year}-12-31"
        date_key = int(f"{target_year}1231")

        is_available = False
        control_table_name = os.environ.get("CONTROL_TABLE_NAME", "solar-fleet-ingestion-control-prod")
        env = os.environ.get("ENVIRONMENT", "prod")
        secret_name = os.environ.get("NREL_SECRET_NAME", f"solar-fleet/nrel-api-key-{env}")

        if event.get("check_nrel_availability", True):
            api_key = ""
            try:
                secret = get_secret(secret_name)
                api_key = secret.get("api_key", "") if isinstance(secret, dict) else (secret or "")
                if not is_placeholder_secret(api_key):
                    secret_email = secret.get("email", "") if isinstance(secret, dict) else ""
                    if secret_email:
                        is_available = check_nrel_year_availability(api_key, target_year, email=secret_email)
                    else:
                        is_available = check_nrel_year_availability(api_key, target_year)
                else:
                    logger.warning("NREL API key unconfigured/placeholder, marking available as False.")
                    is_available = False
            except Exception as e:
                logger.warning(f"Error checking NREL availability: {redact_sensitive_text(e, extra_secrets=(api_key,))}")
                is_available = False

        # If unavailable, record durable pending target year in DynamoDB control table
        if not is_available:
            try:
                control = IngestionControl(control_table_name)
                control.update_watermark(
                    source_name="nsrdb",
                    dataset_name="solar_weather",
                    watermark_date=f"{target_year}-PENDING",
                    status="PENDING_AVAILABILITY",
                    records_processed=0,
                    run_id=run_id
                )
                logger.info(f"Recorded durable pending target year {target_year} in DynamoDB control table.")
            except Exception as ddb_err:
                logger.warning(f"Failed to record pending year in DynamoDB: {ddb_err}")

        result = {
            "run_id": run_id,
            "target_year": target_year,
            "run_date": run_date,
            "date_key": date_key,
            "is_available": is_available,
            "execution_mode": event.get("execution_mode", "standard"),
            "workflow": "annual_nsrdb"
        }
        logger.info(f"Annual NSRDB validation completed: {result}")
        return result

    # 2. Standard Daily Pipeline Branch
    logger.info(f"Normalizing daily pipeline configuration for incoming event: {event_copy}")
    normalized = derive_source_date_inputs(event_copy)
    logger.info(
        f"Derived execution bounds: run_id={normalized['run_id']}, "
        f"run_date={normalized['run_date']}, mode={normalized['execution_mode']}"
    )

    return normalized
