"""One-Time Non-Mutating API Preflight Check for December 30, 2026 (06:00 Asia/Kolkata).

Validates authentication reachability and API contract health for:
- NASA POWER API
- US EIA v2 API
- NREL PVDAQ / OEDI Data Lake
- NREL NSRDB PSM v4 API

STRICT SAFETY CONSTRAINTS:
- Advances no DynamoDB watermarks.
- Writes no data to S3 raw, bronze, silver, gold, or Redshift serving layers.
- Uses minimal low-volume requests (1 record / metadata only).
- Never prints, logs, or persists API keys, secrets, or tokens.
- Publishes summary result to existing SNS topic: solar-fleet-alerts-prod.
"""
import json
import logging
import os
import sys
import time
from typing import Dict, Any, Tuple

import boto3
from botocore import UNSIGNED
from botocore.config import Config

from glue.utils.secrets import is_placeholder_secret, redact_sensitive_text
from ingestion.base_api_client import safe_https_get

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
logger = logging.getLogger("api_preflight")

ALLOWED_NASA_HOSTS = ("power.larc.nasa.gov",)
ALLOWED_EIA_HOSTS = ("api.eia.gov",)
ALLOWED_NREL_HOSTS = ("developer.nlr.gov", "developer.nrel.gov")

ENVIRONMENT = os.environ.get("ENVIRONMENT", "prod").strip().lower()
REGION = os.environ.get("AWS_REGION", "us-east-1")
SNS_TOPIC_ARN = os.environ.get("ALERTS_TOPIC_ARN") or os.environ.get("SNS_ALERTS_TOPIC_ARN", "")
EIA_SECRET_ID = os.environ.get("EIA_SECRET_NAME", f"solar-fleet/eia-api-key-{ENVIRONMENT}")
NREL_SECRET_ID = os.environ.get("NREL_SECRET_NAME", f"solar-fleet/nrel-api-key-{ENVIRONMENT}")


def get_secret(secret_id: str) -> Dict[str, str]:
    """Retrieve secret JSON fields from Secrets Manager without logging raw secrets."""
    sm = boto3.client("secretsmanager", region_name=REGION)
    val = sm.get_secret_value(SecretId=secret_id)["SecretString"]
    try:
        parsed = json.loads(val)
        return {
            "api_key": str(parsed.get("api_key") or parsed.get("apiKey") or "").strip(),
            "email": str(parsed.get("email") or "").strip(),
        }
    except Exception:
        return {"api_key": val.strip(), "email": ""}


def check_nasa_power() -> Tuple[bool, str]:
    """Verify NASA POWER endpoint reachability without API key."""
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
    try:
        t0 = time.time()
        resp = safe_https_get(url, allowed_host_suffixes=ALLOWED_NASA_HOSTS, params=params, timeout=15)
        duration_ms = int((time.time() - t0) * 1000)
        if resp.status_code == 200:
            return True, f"HTTP 200 OK ({duration_ms}ms) - NASA POWER endpoint healthy"
        return False, f"HTTP {resp.status_code} ({duration_ms}ms)"
    except Exception as e:
        return False, f"Exception: {redact_sensitive_text(e)}"


def check_eia() -> Tuple[bool, str]:
    """Verify US EIA v2 API authentication and reachability."""
    url = "https://api.eia.gov/v2/electricity/electric-power-operational-data/data/"
    api_key = ""
    try:
        sec = get_secret(EIA_SECRET_ID)
        api_key = sec.get("api_key", "")
        if is_placeholder_secret(api_key):
            return False, f"Secret '{EIA_SECRET_ID}' missing or placeholder"
        params = {
            "api_key": api_key,
            "frequency": "monthly",
            "data[]": "generation",
            "facets[fueltypeid][]": "SUN",
            "start": "2024-01",
            "end": "2024-01",
            "length": 1
        }
        t0 = time.time()
        resp = safe_https_get(
            url,
            allowed_host_suffixes=ALLOWED_EIA_HOSTS,
            params=params,
            timeout=15,
            extra_secrets=(api_key,),
        )
        duration_ms = int((time.time() - t0) * 1000)
        if resp.status_code == 200:
            data = resp.json().get("response", {}).get("data", [])
            if data:
                return True, f"HTTP 200 OK ({duration_ms}ms) - EIA v2 solar generation query verified"
            return True, f"HTTP 200 OK ({duration_ms}ms) - EIA v2 endpoint reachable"
        return False, f"HTTP {resp.status_code} ({duration_ms}ms)"
    except Exception as e:
        return False, f"Exception: {redact_sensitive_text(e, extra_secrets=(api_key,))}"


def check_pvdaq_oedi() -> Tuple[bool, str]:
    """Verify access to public OEDI data lake for PVDAQ telemetry."""
    try:
        t0 = time.time()
        s3_anon = boto3.client("s3", region_name=REGION, config=Config(signature_version=UNSIGNED))
        resp = s3_anon.list_objects_v2(
            Bucket="oedi-data-lake",
            Prefix="pvdaq/2020/",
            MaxKeys=2,
        )
        duration_ms = int((time.time() - t0) * 1000)
        count = len(resp.get("Contents", []))
        return True, f"S3 ListObjectsV2 OK ({duration_ms}ms) - OEDI PVDAQ lake accessible ({count} objects listed)"
    except Exception as e:
        return False, f"OEDI PVDAQ check failed: {redact_sensitive_text(e)}"


def check_nrel_nsrdb() -> Tuple[bool, str]:
    """Verify NREL NSRDB authentication without downloading full year dataset."""
    url = "https://developer.nlr.gov/api/nsrdb/v2/solar/nsrdb-GOES-aggregated-v4-0-0-download.json"
    api_key = ""
    email = ""
    try:
        sec = get_secret(NREL_SECRET_ID)
        api_key = sec.get("api_key", "")
        email = str(os.environ.get("NREL_API_EMAIL") or sec.get("email") or "").strip()
        if is_placeholder_secret(api_key) or not email:
            return False, "NREL API key or NREL_API_EMAIL missing/placeholder"
        params = {
            "api_key": api_key,
            "wkt": "POINT(-105.1786 39.7408)",
            "names": "2020",
            "attributes": "ghi",
            "email": email,
            "interval": 60,
            "utc": "true"
        }
        t0 = time.time()
        resp = safe_https_get(
            url,
            allowed_host_suffixes=ALLOWED_NREL_HOSTS,
            params=params,
            timeout=15,
            extra_secrets=(api_key, email),
        )
        duration_ms = int((time.time() - t0) * 1000)
        if resp.status_code == 200:
            return True, f"HTTP 200 OK ({duration_ms}ms) - NREL NSRDB authentication & PSM API healthy"
        return False, f"HTTP {resp.status_code} ({duration_ms}ms)"
    except Exception as e:
        return False, f"Exception: {redact_sensitive_text(e, extra_secrets=(api_key, email))}"


def run_preflight(publish_sns: bool = True) -> Dict[str, Any]:
    """Run all preflight checks and report redacted results."""
    logger.info("Executing Preflight Ingestion Reachability Checks...")
    results = {}

    checks = [
        ("NASA_POWER", check_nasa_power),
        ("US_EIA_V2", check_eia),
        ("PVDAQ_OEDI", check_pvdaq_oedi),
        ("NREL_NSRDB", check_nrel_nsrdb)
    ]

    all_passed = True
    for name, fn in checks:
        logger.info(f"Checking {name}...")
        ok, msg = fn()
        safe_msg = redact_sensitive_text(msg)
        results[name] = {"passed": ok, "details": safe_msg}
        status_label = "PASS" if ok else "FAIL"
        logger.info(f"[{status_label}] {name}: {safe_msg}")
        if not ok:
            all_passed = False

    overall_status = "ALL_PASSED" if all_passed else "DEGRADED"

    summary_msg = redact_sensitive_text(
        f"API Preflight Verification ({ENVIRONMENT.upper()}): {overall_status}\n\n"
        f"Checks:\n"
        + "\n".join([f"- {k}: {'PASS' if v['passed'] else 'FAIL'} ({v['details']})" for k, v in results.items()])
        + "\n\nPreflight guarantees: Non-mutating check, zero data written, no watermarks advanced."
    )

    if publish_sns:
        if not SNS_TOPIC_ARN:
            logger.warning("ALERTS_TOPIC_ARN not set; skipping SNS publish.")
        else:
            try:
                sns = boto3.client("sns", region_name=REGION)
                sns.publish(
                    TopicArn=SNS_TOPIC_ARN,
                    Subject=f"{ENVIRONMENT.upper()} API Preflight Check: {overall_status}",
                    Message=summary_msg
                )
                logger.info(f"Published preflight status to SNS: {SNS_TOPIC_ARN}")
            except Exception as e:
                logger.warning(f"Could not publish preflight status to SNS: {redact_sensitive_text(e)}")

    return {
        "status": overall_status,
        "all_passed": all_passed,
        "results": results
    }


if __name__ == "__main__":
    res = run_preflight(publish_sns=False)
    sys.exit(0 if res["all_passed"] else 1)
