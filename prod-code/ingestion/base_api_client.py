"""Base API client with production-grade retry, backoff, and error handling.

This module provides the foundational API client used by all data source
ingestion lambdas. It implements exponential backoff with jitter, HTTP 429
handling, request logging, response validation, and error classification.
"""
import ipaddress
import logging
import os
import random
import time
from abc import ABC, abstractmethod
from dataclasses import dataclass, field
from typing import Any, Dict, Generator, Iterable, Optional, Tuple, Union
from urllib.parse import urljoin, urlparse

import requests
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

logger = logging.getLogger(__name__)


def _is_disallowed_ip_or_local_host(host: str) -> bool:
    """Return True if host is localhost, internal/local domain, or a private/loopback/link-local IP."""
    norm = (host or "").strip().lower().rstrip(".")
    if not norm or norm in ("localhost", "ip6-localhost") or norm.endswith((".local", ".internal")):
        return True
    try:
        ip_obj = ipaddress.ip_address(norm)
        return (
            ip_obj.is_private
            or ip_obj.is_loopback
            or ip_obj.is_link_local
            or ip_obj.is_multicast
            or ip_obj.is_reserved
            or ip_obj.is_unspecified
        )
    except ValueError:
        return False


class APIClientError(Exception):
    """Base exception for API client errors."""
    pass


class NonRetryableError(APIClientError):
    """Exception for errors that should not be retried (e.g., 400 Bad Request)."""
    pass


class RetryableError(APIClientError):
    """Exception for errors that can be retried (e.g., 500, 429)."""
    pass


def validate_outbound_https_url(
    url: str,
    allowed_host_suffixes: Optional[Iterable[str]] = None,
) -> str:
    """Validate an outbound URL enforces HTTPS, no embedded credentials, no internal IPs, and optional host allowlist."""
    raw = str(url or "").strip()
    parsed = urlparse(raw)
    if parsed.scheme.lower() != "https":
        raise APIClientError(f"Blocked non-HTTPS outbound URL scheme: '{parsed.scheme or 'none'}'")
    if parsed.username or parsed.password:
        raise APIClientError("Blocked outbound URL containing embedded userinfo credentials")
    hostname = (parsed.hostname or "").strip().lower().rstrip(".")
    if _is_disallowed_ip_or_local_host(hostname):
        raise APIClientError(f"Blocked disallowed/internal outbound host: '{hostname}'")
    if allowed_host_suffixes is not None:
        suffixes = tuple(s.lower().lstrip("*.") for s in allowed_host_suffixes)
        if not any(hostname == s or hostname.endswith("." + s) for s in suffixes):
            raise APIClientError(f"Blocked untrusted outbound host: '{hostname}'")
    return raw


def safe_https_get(
    url: str,
    *,
    allowed_host_suffixes: Optional[Iterable[str]] = None,
    params: Optional[Dict[str, Any]] = None,
    headers: Optional[Dict[str, str]] = None,
    timeout: int = 15,
    extra_secrets: Iterable[Any] = (),
) -> requests.Response:
    """Execute an outbound HTTPS GET with host/scheme validation, redirect blocking, timeout check, and redacted errors."""
    if isinstance(timeout, bool) or not isinstance(timeout, (int, float)) or timeout <= 0 or timeout > 300:
        raise ValueError(f"Outbound HTTP timeout must be in (0, 300], got: {timeout!r}")

    validated_url = validate_outbound_https_url(url, allowed_host_suffixes=allowed_host_suffixes)
    try:
        response = requests.get(
            validated_url,
            params=params,
            headers=headers,
            timeout=timeout,
            allow_redirects=False,
        )
    except Exception as exc:
        from glue.utils.secrets import redact_sensitive_text
        safe_msg = redact_sensitive_text(exc, extra_secrets=extra_secrets)
        raise APIClientError(f"Outbound HTTPS request failed: {safe_msg}") from None

    status = getattr(response, "status_code", None)
    if status in (301, 302, 303, 307, 308):
        raise APIClientError(f"Blocked unapproved HTTP redirect (status {status})")
    return response


@dataclass
class APIClientMetrics:
    request_count: int = 0
    success_count: int = 0
    failure_count: int = 0
    total_duration_seconds: float = 0.0

class BaseAPIClient(ABC):
    """Abstract base class for API clients."""

    def __init__(
        self,
        base_url: str,
        timeout: int = 30,
        max_retries: int = 5,
        backoff_factor: float = 0.5,
        default_headers: Optional[Dict[str, str]] = None,
        allowed_redirect_hosts: Optional[Tuple[str, ...]] = None,
    ):
        self.base_url = base_url.rstrip("/")
        self.timeout = timeout
        self.max_retries = max_retries
        self.backoff_factor = backoff_factor
        self.allowed_redirect_hosts = allowed_redirect_hosts
        self.metrics = APIClientMetrics()
        
        self._session = requests.Session()
        if default_headers:
            self._session.headers.update(default_headers)
            
        # Configure connection pooling and urllib3 retries (for connection errors)
        try:
            retry_strategy = Retry(
                total=max_retries,
                backoff_factor=backoff_factor,
                status_forcelist=[429, 500, 502, 503, 504],
                allowed_methods=["HEAD", "GET", "OPTIONS", "POST"]
            )
        except TypeError:
            retry_strategy = Retry(
                total=max_retries,
                backoff_factor=backoff_factor,
                status_forcelist=[429, 500, 502, 503, 504],
                method_whitelist=["HEAD", "GET", "OPTIONS", "POST"]
            )
        adapter = HTTPAdapter(max_retries=retry_strategy, pool_connections=10, pool_maxsize=10)
        self._session.mount("https://", adapter)

    def _redact(self, text: Any) -> str:
        from glue.utils.secrets import redact_sensitive_text
        extras = [getattr(self, attr, None) for attr in ("api_key", "email")]
        return redact_sensitive_text(text, extra_secrets=extras)

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc_val, exc_tb):
        self.close()

    def close(self):
        """Close the underlying session."""
        self._session.close()

    def _calculate_backoff(self, attempt: int) -> float:
        """Calculate exponential backoff with full jitter."""
        cap = 60.0 # max 60 seconds
        base_backoff = self.backoff_factor * (2 ** attempt)
        sleep_time = min(cap, base_backoff)
        return random.uniform(0, sleep_time)

    def _execute_request(
        self, 
        method: str, 
        endpoint: str, 
        **kwargs
    ) -> requests.Response:
        """Execute HTTP request with custom retry, backoff, URL validation, and safe redirect checking."""
        url = validate_outbound_https_url(f"{self.base_url}/{endpoint.lstrip('/')}")
        safe_url = self._redact(url)
        kwargs.setdefault('timeout', self.timeout)
        kwargs.setdefault('allow_redirects', False)

        for attempt in range(self.max_retries + 1):
            start_time = time.time()
            self.metrics.request_count += 1
            
            try:
                logger.info(f"API Request: {method} {safe_url} (Attempt {attempt+1}/{self.max_retries+1})")
                response = self._session.request(method, url, **kwargs)
                duration = time.time() - start_time
                self.metrics.total_duration_seconds += duration

                # Reject or explicitly validate HTTP redirects against SSRF / downgrade
                if getattr(response, "status_code", None) in (301, 302, 303, 307, 308):
                    loc = (getattr(response, "headers", None) or {}).get("Location", "")
                    if not loc:
                        raise NonRetryableError(f"HTTP redirect missing Location header on {safe_url}")
                    next_url = urljoin(url, loc)
                    allowed_hosts = self.allowed_redirect_hosts or (urlparse(self.base_url).hostname or "",)
                    validate_outbound_https_url(next_url, allowed_host_suffixes=allowed_hosts)
                    raise NonRetryableError(f"Blocked unapproved redirect target from {safe_url}")

                # Handle 429 Too Many Requests explicitly based on header
                if response.status_code == 429:
                    self.metrics.failure_count += 1
                    retry_after = response.headers.get("Retry-After")
                    if retry_after and retry_after.isdigit():
                        sleep_time = int(retry_after)
                    else:
                        sleep_time = self._calculate_backoff(attempt)
                    
                    if attempt < self.max_retries:
                        logger.warning(f"Rate limited (429). Retrying after {sleep_time}s...")
                        time.sleep(sleep_time)
                        continue
                    else:
                        raise RetryableError(f"Max retries exceeded for 429 Rate Limit on {safe_url}")

                # Raise for status to handle other errors
                response.raise_for_status()

                # Validate response content type if it's supposed to be JSON
                content_type = response.headers.get("Content-Type", "")
                if "application/json" in content_type:
                    try:
                        response.json() # Verify it's parseable
                    except ValueError as e:
                        raise NonRetryableError(f"Invalid JSON response: {self._redact(e)}") from None

                self.metrics.success_count += 1
                logger.debug(f"API Request successful in {duration:.2f}s")
                return response

            except requests.exceptions.HTTPError as e:
                self.metrics.failure_count += 1
                status_code = e.response.status_code
                safe_err = self._redact(e)
                
                # 5xx are retryable, 4xx (except 429 handled above) are non-retryable
                if 500 <= status_code < 600:
                    if attempt < self.max_retries:
                        sleep_time = self._calculate_backoff(attempt)
                        logger.warning(f"Server error {status_code}. Retrying after {sleep_time:.2f}s...")
                        time.sleep(sleep_time)
                        continue
                    else:
                        raise RetryableError(f"Max retries exceeded for server error {status_code}: {safe_err}") from None
                else:
                    raise NonRetryableError(f"Client error {status_code}: {safe_err}") from None

            except (requests.exceptions.ConnectionError, requests.exceptions.Timeout) as e:
                self.metrics.failure_count += 1
                safe_err = self._redact(e)
                if attempt < self.max_retries:
                    sleep_time = self._calculate_backoff(attempt)
                    logger.warning(f"Connection/Timeout error ({safe_err}). Retrying after {sleep_time:.2f}s...")
                    time.sleep(sleep_time)
                    continue
                else:
                    raise RetryableError(f"Max retries exceeded for connection/timeout error: {safe_err}") from None
            except APIClientError:
                raise
            except Exception as e:
                self.metrics.failure_count += 1
                raise NonRetryableError(f"Unexpected error during API request: {self._redact(e)}") from None

        raise RetryableError("Max retries exceeded")

    @property
    def session(self) -> requests.Session:
        """Return the underlying requests.Session."""
        return self._session

    def get(self, endpoint: str, params: Optional[Dict] = None, **kwargs) -> requests.Response:
        """Perform a GET request."""
        return self._execute_request("GET", endpoint, params=params, **kwargs)

    def post(self, endpoint: str, json: Optional[Dict] = None, **kwargs) -> requests.Response:
        """Perform a POST request."""
        return self._execute_request("POST", endpoint, json=json, **kwargs)

    def paginate(self, endpoint: str, **kwargs) -> Generator[Dict[str, Any], None, None]:
        """
        Default pagination implementation.
        Yields records from response if JSON array, or yields the response dict.
        Subclasses with custom cursor or offset pagination may override.
        
        Yields:
            Parsed JSON records.
        """
        response = self.get(endpoint, **kwargs)
        data = response.json()
        if isinstance(data, list):
            yield from data
        elif isinstance(data, dict):
            yield data

    def stream_download_to_s3(
        self,
        endpoint: str,
        bucket: str,
        key: str,
        params: Optional[Dict] = None,
        s3_client: Optional[Any] = None,
        chunk_size: int = 8 * 1024 * 1024
    ) -> int:
        """
        Stream large payloads directly to S3 without buffering in driver/lambda memory.
        Enables memory-bounded ingestion for large backfills up to 500 GB.
        Returns total bytes transferred.
        """
        import boto3
        s3 = s3_client or boto3.client("s3")
        url = f"{self.base_url}/{endpoint.lstrip('/')}"
        safe_url = self._redact(url)
        logger.info(f"Streaming GET request from {safe_url} to s3://{bucket}/{key}")
        
        start_time = time.time()
        try:
            with self._session.get(url, params=params, stream=True, timeout=self.timeout) as resp:
                resp.raise_for_status()
                # upload_fileobj streams chunk by chunk using multipart upload under the hood
                s3.upload_fileobj(resp.raw, bucket, key)
        except Exception as e:
            raise APIClientError(f"Streaming download failed for {safe_url}: {self._redact(e)}") from None
        
        duration = time.time() - start_time
        head = s3.head_object(Bucket=bucket, Key=key)
        total_bytes = head.get("ContentLength", 0)
        self.metrics.success_count += 1
        self.metrics.total_duration_seconds += duration
        logger.info(f"Streamed {total_bytes / (1024*1024):.2f} MB to s3://{bucket}/{key} in {duration:.2f}s")
        return total_bytes

    def get_metrics(self) -> Dict[str, Any]:
        """Return the collected metrics."""
        return {
            "request_count": self.metrics.request_count,
            "success_count": self.metrics.success_count,
            "failure_count": self.metrics.failure_count,
            "total_duration_seconds": self.metrics.total_duration_seconds
        }
