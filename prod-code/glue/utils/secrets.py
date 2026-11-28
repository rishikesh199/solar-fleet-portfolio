"""Secrets Manager integration with fail-closed support and log/exception redaction."""
import json
import logging
import re
from typing import Any, Dict, Iterable, Union

import boto3

logger = logging.getLogger(__name__)

_secrets_cache: Dict[str, Union[Dict[str, Any], str]] = {}

_QUERY_PARAM_SECRET_RE = re.compile(
    r"(?i)([?&](?:api_key|apikey|token|access_token|secret|password|passwd|client_secret|email)=)[^&\s\"'<>]+"
)
_AWS_KEY_RE = re.compile(r"\b(?:AKIA|ASIA|ABIA|ACCA)[0-9A-Z]{16}\b")

_PLACEHOLDER_MARKERS = frozenset({
    "placeholder",
    "placeholder-api-key",
    "demo_key",
    "prod_pending_promotion",
    "prod_credentials_not_seeded_until_cutover",
    "prod_admin_pending_promotion",
    "placeholder_no_fake_credentials",
})


class SecretRetrievalError(RuntimeError):
    """Raised when Secrets Manager retrieval fails in fail-closed (e.g., PROD) mode."""


def redact_sensitive_text(text: Any, extra_secrets: Iterable[Any] = ()) -> str:
    """Scrub API keys, query credentials, emails, and known secret literals from log/error text."""
    sanitized = str(text or "")
    for secret_val in extra_secrets:
        if secret_val and isinstance(secret_val, str) and len(secret_val) >= 4:
            sanitized = sanitized.replace(secret_val, "[REDACTED]")
    sanitized = _QUERY_PARAM_SECRET_RE.sub(r"\1[REDACTED]", sanitized)
    sanitized = _AWS_KEY_RE.sub("[REDACTED_AWS_KEY]", sanitized)
    return sanitized


def is_placeholder_secret(value: Any) -> bool:
    """Return True if a secret value is empty or matches any non-production placeholder marker."""
    if value is None:
        return True
    if isinstance(value, dict):
        status = str(value.get("status", "")).strip().lower()
        api_key = str(value.get("api_key", "")).strip().lower()
        username = str(value.get("username", "")).strip().lower()
        if any(m in status or m in username for m in ("placeholder", "pending_promotion", "not_seeded")):
            return True
        if api_key:
            return is_placeholder_secret(api_key)
        return not bool(username)
    norm = str(value).strip().lower()
    if not norm:
        return True
    return norm in _PLACEHOLDER_MARKERS or "pending_promotion" in norm or "placeholder" in norm


def get_secret(
    secret_name: str,
    region_name: str = "us-east-1",
    fail_closed: bool = False,
) -> Union[Dict[str, Any], str]:
    """Get secret by name using boto3 with caching and optional fail-closed error propagation."""
    if secret_name in _secrets_cache:
        return _secrets_cache[secret_name]

    session = boto3.session.Session()
    client = session.client(service_name="secretsmanager", region_name=region_name)

    try:
        response = client.get_secret_value(SecretId=secret_name)
        if "SecretString" in response:
            secret = response["SecretString"]
            try:
                secret_parsed = json.loads(secret)
                _secrets_cache[secret_name] = secret_parsed
                return secret_parsed
            except json.JSONDecodeError:
                _secrets_cache[secret_name] = secret
                return secret
        raise ValueError("Binary secrets not supported yet.")
    except Exception as e:
        safe_err = redact_sensitive_text(e)
        if fail_closed:
            logger.error(f"Secret retrieval failed (fail-closed) for {secret_name}: {safe_err}")
            raise SecretRetrievalError(f"Unable to retrieve secret '{secret_name}': {safe_err}") from None
        logger.warning(f"Warning: Could not retrieve secret {secret_name}: {safe_err}. Returning empty fallback dict.")
        return {}


