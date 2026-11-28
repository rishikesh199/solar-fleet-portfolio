"""NSRDB API client for solar radiation data retrieval."""
import logging
from io import StringIO
from typing import Optional, Dict, Any
import requests

from urllib.parse import urljoin
from ingestion.base_api_client import BaseAPIClient, APIClientError, validate_outbound_https_url

logger = logging.getLogger(__name__)


import io
import os
import time
import zipfile

ALLOWED_NSRDB_DOWNLOAD_HOSTS = (".nrel.gov", ".nlr.gov", ".amazonaws.com")
MAX_NSRDB_COMPRESSED_BYTES = 100 * 1024 * 1024
MAX_NSRDB_UNCOMPRESSED_BYTES = 250 * 1024 * 1024


class NSRDBClient(BaseAPIClient):
    """Client for NLR / NREL NSRDB PSM v4 API."""

    def __init__(self, api_key: str, email: Optional[str] = None, **kwargs):
        super().__init__(
            base_url="https://developer.nlr.gov/api/nsrdb/v2/solar/",
            allowed_redirect_hosts=ALLOWED_NSRDB_DOWNLOAD_HOSTS,
            **kwargs,
        )
        self.api_key = api_key
        resolved_email = email if email is not None else os.environ.get("NREL_API_EMAIL", "")
        self.email = str(resolved_email or "").strip()

    def _download_validated_archive(
        self,
        download_url: str,
        max_redirects: int = 3,
        max_compressed_bytes: int = MAX_NSRDB_COMPRESSED_BYTES,
    ) -> Any:
        """Download NSRDB archive only from allowlisted HTTPS hosts with redirect and payload caps."""
        current_url = validate_outbound_https_url(download_url, allowed_host_suffixes=ALLOWED_NSRDB_DOWNLOAD_HOSTS)
        csv_resp = None
        for attempt in range(8):
            try:
                hop_url = current_url
                for _hop in range(max_redirects + 1):
                    resp = self.session.get(hop_url, timeout=self.timeout, allow_redirects=False)
                    if resp.status_code in (301, 302, 303, 307, 308):
                        loc = (getattr(resp, "headers", None) or {}).get("Location", "")
                        if not loc:
                            raise APIClientError("NSRDB archive redirect missing Location header")
                        hop_url = validate_outbound_https_url(
                            urljoin(hop_url, loc),
                            allowed_host_suffixes=ALLOWED_NSRDB_DOWNLOAD_HOSTS,
                        )
                        continue
                    break
                else:
                    raise APIClientError("Exceeded maximum allowed redirects while downloading NSRDB archive")

                if resp.status_code == 200:
                    csv_resp = resp
                    break
                logger.info(f"Archive still preparing ({resp.status_code}), waiting 5s (attempt {attempt+1}/8)...")
            except APIClientError:
                raise
            except Exception as poll_err:
                logger.info(f"Waiting for archive: {self._redact(poll_err)}")
            time.sleep(5)

        if not csv_resp:
            csv_resp = self.session.get(current_url, timeout=self.timeout, allow_redirects=False)
            if csv_resp.status_code in (301, 302, 303, 307, 308):
                raise APIClientError("Unfollowed redirect on final NSRDB archive download")
            csv_resp.raise_for_status()

        raw_bytes = getattr(csv_resp, "content", b"")
        if isinstance(raw_bytes, (bytes, bytearray)) and len(raw_bytes) > max_compressed_bytes:
            raise APIClientError(
                f"NSRDB archive exceeded compressed size limit ({len(raw_bytes)} > {max_compressed_bytes} bytes)"
            )
        return csv_resp

    def _extract_safe_csv_from_zip(
        self,
        raw_bytes: bytes,
        max_uncompressed_bytes: int = MAX_NSRDB_UNCOMPRESSED_BYTES,
    ) -> str:
        """Extract first valid CSV member from zip while preventing zip bombs and path traversal."""
        with zipfile.ZipFile(io.BytesIO(raw_bytes)) as zf:
            csv_infos = [info for info in zf.infolist() if info.filename.lower().endswith(".csv")]
            if not csv_infos:
                raise APIClientError("No CSV file found inside NSRDB zip archive")

            total_declared = sum(max(0, info.file_size) for info in zf.infolist())
            if total_declared > max_uncompressed_bytes:
                raise APIClientError(
                    f"NSRDB zip archive exceeded declared uncompressed size limit ({total_declared} bytes)"
                )

            member = csv_infos[0]
            norm_name = member.filename.replace("\\", "/")
            if norm_name.startswith("/") or ".." in norm_name.split("/"):
                raise APIClientError(f"Unsafe zip member path detected: '{member.filename}'")

            with zf.open(member, "r") as stream:
                extracted = stream.read(max_uncompressed_bytes + 1)
            if len(extracted) > max_uncompressed_bytes:
                raise APIClientError(
                    f"NSRDB zip member exceeded uncompressed size limit ({max_uncompressed_bytes} bytes)"
                )
            return extracted.decode("utf-8", errors="ignore")

    def fetch_raw_csv(
        self,
        latitude: float,
        longitude: float,
        year: int,
        attributes: Optional[str] = None,
        leap_day: bool = False,
        max_compressed_bytes: int = MAX_NSRDB_COMPRESSED_BYTES,
        max_uncompressed_bytes: int = MAX_NSRDB_UNCOMPRESSED_BYTES,
    ) -> str:
        """
        Fetch raw CSV text from NSRDB for a specific coordinate and year.
        """
        if os.environ.get("ENVIRONMENT", "dev").strip().lower() == "prod" and not self.email:
            raise ValueError("NREL_API_EMAIL must be configured in prod for NSRDB requests.")

        endpoint = "nsrdb-GOES-aggregated-v4-0-0-download.json"
        if attributes is None:
            attributes = (
                "ghi,dni,dhi,air_temperature,wind_speed,wind_direction,"
                "surface_pressure,relative_humidity,solar_zenith_angle,clearsky_ghi,clearsky_dni,clearsky_dhi"
            )

        params = {
            "api_key": self.api_key,
            "wkt": f"POINT({longitude} {latitude})",
            "names": str(year),
            "attributes": attributes,
            "utc": "true",
            "interval": 60,
            "leap_day": "true" if leap_day else "false",
        }
        if self.email:
            params["email"] = self.email

        response = self.get(endpoint, params=params)
        data = response.json()

        if "outputs" in data and "downloadUrl" in data["outputs"]:
            csv_url = data["outputs"]["downloadUrl"]
            logger.info("Polling for NSRDB archive to finish generation on NLR backend...")
            csv_resp = self._download_validated_archive(csv_url, max_compressed_bytes=max_compressed_bytes)

            raw_bytes = getattr(csv_resp, "content", b"")
            is_zip = csv_url.lower().split("?", 1)[0].endswith(".zip") or (
                isinstance(raw_bytes, (bytes, bytearray)) and raw_bytes[:2] == b"PK"
            )
            if is_zip:
                return self._extract_safe_csv_from_zip(raw_bytes, max_uncompressed_bytes=max_uncompressed_bytes)

            return csv_resp.text
        elif "errors" in data:
            raise APIClientError(f"NSRDB API returned error: {self._redact(data['errors'])}")
        else:
            raise APIClientError(f"NSRDB downloadUrl missing in response: {list(data.keys())}")

    def fetch_irradiance(self, latitude: float, longitude: float, year: int) -> Any:
        """
        Fetch NSRDB irradiance and parse into a Pandas DataFrame (skipping metadata rows)
        or list of dicts if pandas is not available.
        """
        raw_csv = self.fetch_raw_csv(latitude=latitude, longitude=longitude, year=year)
        if not raw_csv or not raw_csv.strip():
            logger.warning("Empty NSRDB CSV received.")
            return None

        try:
            import pandas as pd
            return pd.read_csv(StringIO(raw_csv), skiprows=2)
        except ImportError:
            import csv
            lines = raw_csv.strip().splitlines()[2:]
            return list(csv.DictReader(lines))
