"""Stage 1 Security Regression Tests covering Batches A-D."""
import fnmatch
import os
import shutil
import stat
import subprocess
from pathlib import Path

import pytest


PROJECT_ROOT = Path(__file__).resolve().parent.parent.parent


# ==============================================================================
# Batch A: Cleanup Confirmation Guard, Docker/Git Exclusions & Bundle Hygiene
# ==============================================================================

def _find_bash():
    for cand in (
        r"C:\Users\WNXY7915\AppData\Local\Programs\Git\bin\bash.exe",
        r"C:\Program Files\Git\bin\bash.exe",
        shutil.which("bash"),
    ):
        if cand and Path(cand).exists():
            return str(cand)
    return None


@pytest.mark.parametrize("user_inputs", ["n\nn\n", "\n\n", "y\nn\n", "y\n\n"])
def test_cleanup_sh_never_deletes_buckets_on_n_or_enter(tmp_path, user_inputs):
    """Entering N or Enter on cleanup.sh bucket prompt must NEVER invoke aws s3 rm or delete-bucket."""
    bash_exe = _find_bash()
    if not bash_exe:
        pytest.skip("bash executable unavailable in environment")

    bin_dir = tmp_path / "bin"
    bin_dir.mkdir()
    inv_log = tmp_path / "invocations.log"

    # Shim terraform and aws commands to log invocations offline without touching AWS
    tf_shim = bin_dir / "terraform"
    tf_shim.write_text(
        f"#!/bin/bash\necho \"terraform $*\" >> {inv_log.as_posix()!r}\nexit 0\n",
        encoding="utf-8",
    )
    tf_shim.chmod(tf_shim.stat().st_mode | stat.S_IEXEC)

    aws_shim = bin_dir / "aws"
    aws_shim.write_text(
        "#!/bin/bash\n"
        "if [[ \"$1\" == \"s3api\" && \"$2\" == \"list-buckets\" ]]; then\n"
        "  echo \"solar-fleet-data-dev-dummy\"\n"
        "  exit 0\n"
        "fi\n"
        f"echo \"aws $*\" >> {inv_log.as_posix()!r}\nexit 0\n",
        encoding="utf-8",
    )
    aws_shim.chmod(aws_shim.stat().st_mode | stat.S_IEXEC)

    # Copy script + fake infra/terraform dir into isolated tmp_path
    (tmp_path / "infra" / "terraform").mkdir(parents=True)
    script_copy = tmp_path / "cleanup.sh"
    script_copy.write_text((PROJECT_ROOT / "scripts" / "cleanup.sh").read_text(encoding="utf-8"), encoding="utf-8")

    env = dict(os.environ)
    env["PATH"] = f"{bin_dir.as_posix()}:{env.get('PATH', '')}"

    res = subprocess.run(
        [bash_exe, script_copy.as_posix(), "dev"],
        cwd=str(tmp_path),
        input=user_inputs,
        encoding="utf-8",
        errors="replace",
        capture_output=True,
        env=env,
        timeout=15,
    )
    log_txt = inv_log.read_text(encoding="utf-8") if inv_log.exists() else ""

    assert "aws s3 rm" not in log_txt, f"Destructive S3 rm triggered for input {user_inputs!r}: {log_txt}"
    assert "delete-bucket" not in log_txt, f"Destructive delete-bucket triggered for input {user_inputs!r}: {log_txt}"
    if user_inputs.startswith(("n", "\n")):
        assert res.returncode == 1
        assert "terraform" not in log_txt


def test_cleanup_scripts_do_not_use_auto_approve_or_inverted_bucket_check():
    sh_txt = (PROJECT_ROOT / "scripts" / "cleanup.sh").read_text(encoding="utf-8")
    ps1_txt = (PROJECT_ROOT / "scripts" / "cleanup.ps1").read_text(encoding="utf-8")
    assert "-auto-approve" not in sh_txt
    assert "-auto-approve" not in ps1_txt
    assert "if [[ ! $REPLY =~ ^[Yy]$ ]]\n    then\n        echo \"Emptying" not in sh_txt
    assert "if [[ $REPLY =~ ^[Yy]$ ]]" in sh_txt


def _matches_ignore(rel_path: str, ignore_lines: list[str]) -> bool:
    rel_posix = rel_path.replace("\\", "/")
    parts = rel_posix.split("/")
    matched = False
    for raw in ignore_lines:
        pat = raw.split("#", 1)[0].strip()
        if not pat:
            continue
        neg = pat.startswith("!")
        if neg:
            pat = pat[1:]
        norm_pat = pat.rstrip("/")
        hit = False
        if norm_pat.startswith("**/"):
            sub_pat = norm_pat[3:]
            hit = fnmatch.fnmatch(rel_posix, norm_pat) or fnmatch.fnmatch(parts[-1], sub_pat) or any(
                fnmatch.fnmatch(p, sub_pat) for p in parts
            )
        elif "/" in norm_pat:
            hit = fnmatch.fnmatch(rel_posix, norm_pat) or rel_posix.startswith(norm_pat + "/")
        else:
            hit = fnmatch.fnmatch(parts[-1], norm_pat) or any(fnmatch.fnmatch(p, norm_pat) for p in parts)
        if hit:
            matched = not neg
    return matched


def test_sensitive_files_excluded_from_dockerignore_and_source_bundle():
    """TF states, plans, tfvars, keys, envs, zips, and scan dumps must never enter Docker context or cloud bundles."""
    from scripts.package_cloud_source_bundle import is_excluded_bundle_path

    dockerignore_lines = (PROJECT_ROOT / ".dockerignore").read_text(encoding="utf-8").splitlines()
    gitignore_lines = (PROJECT_ROOT / ".gitignore").read_text(encoding="utf-8").splitlines()

    sensitive_samples = [
        "infra/terraform/terraform.tfstate",
        "infra/terraform/terraform.tfstate.backup",
        "infra/terraform/prod/terraform.tfstate",
        "infra/terraform/prod/terraform.tfstate.backup",
        "infra/terraform/canary/terraform.tfstate",
        "infra/terraform/prod/tfplan_security_update",
        "infra/terraform/tfplan",
        "infra/terraform/prod/terraform.tfvars",
        "infra/terraform/terraform.tfvars",
        "infra/terraform/modules/lambda/lambda_bundle.zip",
        "scripts/secret_scan_results.json",
        "scripts/deep_iam_audit_dump.json",
        ".env",
        ".env.prod",
        "certs/private.key",
        "temp_spark_log.json.5abDeE9C",
    ]

    for sample in sensitive_samples:
        assert _matches_ignore(sample, dockerignore_lines), f".dockerignore missed {sample}"
        assert _matches_ignore(sample, gitignore_lines), f".gitignore missed {sample}"
        assert is_excluded_bundle_path(sample), f"source_bundle missed {sample}"

    # Non-sensitive TF & example files must remain eligible
    assert not is_excluded_bundle_path("infra/terraform/prod/iam.tf")
    assert not is_excluded_bundle_path("infra/terraform/terraform.tfvars.example")

    dockerfile_cloud = (PROJECT_ROOT / "docker" / "Dockerfile").read_text(encoding="utf-8")
    dockerfile_dev = (PROJECT_ROOT / "Dockerfile.glue").read_text(encoding="utf-8")
    compose_txt = (PROJECT_ROOT / "docker-compose.yml").read_text(encoding="utf-8")
    assert "COPY dist/" not in dockerfile_cloud
    assert "775" not in dockerfile_cloud
    assert "DISABLE_SSL=true" not in dockerfile_dev
    assert "--allow-root" not in compose_txt
    assert '"127.0.0.1:8888:8888"' in compose_txt


# ==============================================================================
# Batch B: Secret-Safe Logging, Required Config & Fail-Closed PROD Handling
# ==============================================================================

def test_no_api_key_in_logs_exceptions_or_tracebacks(caplog, monkeypatch):
    """API keys in query params or client attrs must never appear in logs, exceptions, or tracebacks."""
    import logging
    import traceback
    import requests
    from ingestion.eia.eia_client import EIAClient
    from ingestion.base_api_client import NonRetryableError

    caplog.set_level(logging.DEBUG)
    fake_secret = "SUPER_SECRET_EIA_KEY_987654321"
    client = EIAClient(api_key=fake_secret)

    leaked_url = f"https://api.eia.gov/v2/test/?api_key={fake_secret}&frequency=monthly"
    mock_resp = type("Resp", (), {"status_code": 403, "headers": {}, "url": leaked_url})()
    http_err = requests.exceptions.HTTPError(f"403 Client Error: Forbidden for url: {leaked_url}", response=mock_resp)

    monkeypatch.setattr(client._session, "request", lambda *a, **kw: (_ for _ in ()).throw(http_err))

    captured_exc = ""
    captured_tb = ""
    with pytest.raises(NonRetryableError) as exc_info:
        try:
            client.get("test/")
        except Exception:
            captured_tb = traceback.format_exc()
            raise
    captured_exc = str(exc_info.value)

    assert fake_secret not in captured_exc
    assert fake_secret not in captured_tb
    assert fake_secret not in caplog.text


def test_preflight_redacts_api_keys_from_details_and_sns(monkeypatch):
    """config_validator preflight and scripts/preflight/api_preflight must redact API keys before SNS/return."""
    from ingestion.config_validator import lambda_handler as cv

    fake_eia_key = "SECRET_EIA_TOKEN_ABCXYZ"
    fake_nrel_key = "SECRET_NREL_TOKEN_LMNOPQ"
    fake_email = "ops-telemetry@solar-fleet.invalid"

    monkeypatch.setenv("ENVIRONMENT", "prod")
    monkeypatch.setenv("ALERTS_TOPIC_ARN", "arn:aws:sns:us-east-1:458563125213:solar-fleet-alerts-prod")
    monkeypatch.setenv("NREL_API_EMAIL", fake_email)

    def _fake_get_secret(name, **kwargs):
        if "eia" in name:
            return {"api_key": fake_eia_key}
        return {"api_key": fake_nrel_key}

    monkeypatch.setattr(cv, "get_secret", _fake_get_secret)

    import requests

    def _fake_requests_get(url, params=None, **kwargs):
        if "eia.gov" in url:
            raise requests.exceptions.ConnectionError(f"Failed for https://api.eia.gov/v2/?api_key={fake_eia_key}")
        if "nlr.gov" in url:
            raise requests.exceptions.HTTPError(f"401 Unauthorized: https://developer.nlr.gov/?api_key={fake_nrel_key}&email={fake_email}")
        return type("R", (), {"status_code": 200})()

    monkeypatch.setattr(requests, "get", _fake_requests_get)

    sent_sns = []

    class _FakeSNS:
        def publish(self, **kw):
            sent_sns.append(kw)

    class _FakeS3:
        def list_objects_v2(self, **kw):
            return {"Contents": [{"Key": "k1"}]}

    def _fake_boto3_client(svc, **kw):
        return _FakeSNS() if svc == "sns" else _FakeS3()

    import boto3
    monkeypatch.setattr(boto3, "client", _fake_boto3_client)

    res = cv.run_api_preflight(publish_sns=True)
    serialized = str(res) + str(sent_sns)

    assert res["status"] == "DEGRADED"
    assert len(sent_sns) == 1
    assert fake_eia_key not in serialized
    assert fake_nrel_key not in serialized
    assert fake_email not in serialized


def test_prod_secret_failures_never_return_false_success(monkeypatch):
    """In ENVIRONMENT=prod, secret lookup failures or placeholder keys must raise instead of returning SUCCESS."""
    from ingestion.eia.lambda_handler import handler as eia_handler
    from ingestion.nrel_nsrdb.lambda_handler import handler as nsrdb_handler
    from glue.utils.secrets import SecretRetrievalError, get_secret, _secrets_cache
    import boto3

    _secrets_cache.clear()
    monkeypatch.setenv("ENVIRONMENT", "prod")
    monkeypatch.setenv("CONTROL_TABLE_NAME", "solar-fleet-ingestion-control-prod")
    monkeypatch.setenv("DATA_LAKE_BUCKET", "solar-fleet-data-prod-213d3bb7")
    monkeypatch.setenv("NREL_API_EMAIL", "ops@solar-fleet.invalid")

    # 1. Direct Secrets Manager exception in fail_closed=True must raise SecretRetrievalError
    class _BrokenSM:
        def get_secret_value(self, **kw):
            raise RuntimeError("AccessDeniedException")

    monkeypatch.setattr(boto3.session.Session, "client", lambda *a, **kw: _BrokenSM())
    with pytest.raises(SecretRetrievalError):
        get_secret("solar-fleet/eia-api-key-prod", fail_closed=True)

    # 2. Placeholder PROD secret in EIA & NSRDB Lambdas must raise, never return SUCCESS
    monkeypatch.setattr("ingestion.eia.lambda_handler.IngestionControl", lambda *a, **kw: type("C", (), {"record_run_end": lambda *x, **y: None})())
    monkeypatch.setattr("ingestion.nrel_nsrdb.lambda_handler.IngestionControl", lambda *a, **kw: type("C", (), {"record_run_end": lambda *x, **y: None})())
    monkeypatch.setattr("ingestion.eia.lambda_handler.get_secret", lambda *a, **kw: {"api_key": "PROD_PENDING_PROMOTION"})
    monkeypatch.setattr("ingestion.nrel_nsrdb.lambda_handler.get_secret", lambda *a, **kw: {"api_key": "placeholder"})

    with pytest.raises(RuntimeError):
        eia_handler({"run_date": "2026-11-08"}, None)

    with pytest.raises(RuntimeError):
        nsrdb_handler({"run_date": "2026-11-08"}, None)


def test_no_personal_email_pii_in_runtime_or_preflight_code():
    """Runtime ingestion handlers/clients and preflight scripts must not contain personal Gmail addresses."""
    for rel in [
        "ingestion/nrel_nsrdb/nsrdb_client.py",
        "ingestion/nrel_nsrdb/lambda_handler.py",
        "ingestion/config_validator/lambda_handler.py",
        "scripts/preflight/api_preflight.py",
    ]:
        txt = (PROJECT_ROOT / rel).read_text(encoding="utf-8")
        assert "@gmail.com" not in txt.lower(), f"Personal email PII remained in {rel}"


# ==============================================================================
# Batch C: URL / Redirect / Archive Limits, TLS/Timeouts & SQL Validation
# ==============================================================================

@pytest.mark.parametrize(
    "bad_url",
    [
        "http://developer.nrel.gov/download.csv",
        "file:///etc/passwd",
        "https://169.254.169.254/latest/meta-data/",
        "https://127.0.0.1/internal",
        "https://10.0.0.5/secret.csv",
        "https://user:pass@developer.nrel.gov/download.csv",
        "https://evil.attacker.example/payload.zip",
    ],
)
def test_unsafe_outbound_and_download_urls_rejected(bad_url):
    """Non-HTTPS, metadata/private IPs, userinfo, and untrusted hosts must be rejected before network requests."""
    from ingestion.base_api_client import APIClientError, validate_outbound_https_url
    from ingestion.nrel_nsrdb.nsrdb_client import ALLOWED_NSRDB_DOWNLOAD_HOSTS

    with pytest.raises(APIClientError):
        validate_outbound_https_url(bad_url, allowed_host_suffixes=ALLOWED_NSRDB_DOWNLOAD_HOSTS)


def test_unsafe_http_redirects_rejected(monkeypatch):
    """HTTP 302 redirects to internal/HTTP/untrusted locations must raise cleanly in BaseAPIClient & NSRDBClient."""
    from ingestion.base_api_client import BaseAPIClient, APIClientError, NonRetryableError
    from ingestion.nrel_nsrdb.nsrdb_client import NSRDBClient

    class _DummyClient(BaseAPIClient):
        pass

    dummy = _DummyClient(base_url="https://api.example.com", max_retries=0)
    redir_resp = type("Resp", (), {"status_code": 302, "headers": {"Location": "http://169.254.169.254/latest/meta-data/"}})()
    monkeypatch.setattr(dummy._session, "request", lambda *a, **kw: redir_resp)

    with pytest.raises((NonRetryableError, APIClientError)):
        dummy.get("v1/test")

    nsrdb = NSRDBClient(api_key="mock_key")
    bad_redir = type("Resp", (), {"status_code": 302, "headers": {"Location": "https://evil.attacker.com/steal.zip"}})()
    monkeypatch.setattr(nsrdb.session, "get", lambda *a, **kw: bad_redir)

    with pytest.raises(APIClientError):
        nsrdb._download_validated_archive("https://developer.nrel.gov/archive.zip")


def test_oversized_archive_and_zip_slip_rejected(monkeypatch):
    """Oversized compressed/uncompressed archives and zip-slip '..' paths must raise APIClientError."""
    import io
    import zipfile
    from ingestion.base_api_client import APIClientError
    from ingestion.nrel_nsrdb.nsrdb_client import NSRDBClient

    client = NSRDBClient(api_key="mock_key")

    # 1. Compressed size limit
    big_bytes = b"X" * 2048
    big_resp = type("R", (), {"status_code": 200, "headers": {}, "content": big_bytes, "raise_for_status": lambda self: None})()
    monkeypatch.setattr(client.session, "get", lambda *a, **kw: big_resp)
    with pytest.raises(APIClientError, match="compressed size limit"):
        client._download_validated_archive("https://developer.nrel.gov/data.zip", max_compressed_bytes=1024)

    # 2. Uncompressed zip bomb limit
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w", zipfile.ZIP_DEFLATED) as zf:
        zf.writestr("big.csv", "a,b\n" + ("1,2\n" * 500))
    with pytest.raises(APIClientError, match="uncompressed size limit"):
        client._extract_safe_csv_from_zip(buf.getvalue(), max_uncompressed_bytes=200)

    # 3. Zip-slip member path
    buf2 = io.BytesIO()
    with zipfile.ZipFile(buf2, "w") as zf:
        zf.writestr("../../outside.csv", "a,b\n1,2\n")
    with pytest.raises(APIClientError, match="Unsafe zip member path"):
        client._extract_safe_csv_from_zip(buf2.getvalue(), max_uncompressed_bytes=10_000)


def test_redshift_sql_input_validation_blocks_injection():
    """Malicious schema, bucket, run_id, IAM role, or view inputs must be rejected by redshift_loader."""
    from glue.utils.redshift_loader import build_staging_load_sql, validate_redshift_serving_state

    with pytest.raises(ValueError):
        build_staging_load_sql("dim_site", bucket="valid-bucket", run_id="r1", schema="solar_analytics; DROP TABLE dim_site")
    with pytest.raises(ValueError):
        build_staging_load_sql("dim_site", bucket="bad'bucket", run_id="r1")
    with pytest.raises(ValueError):
        build_staging_load_sql("dim_site", bucket="valid-bucket", run_id="r1'; DROP TABLE x;--")
    with pytest.raises(ValueError):
        build_staging_load_sql("dim_site", bucket="valid-bucket", run_id="r1", iam_role_clause="default' OR '1'='1")

    with pytest.raises(ValueError):
        validate_redshift_serving_state(client=None, database="db", workgroup_name="wg", schema="public; SELECT 1")
    with pytest.raises(ValueError):
        validate_redshift_serving_state(
            client=None,
            database="db",
            workgroup_name="wg",
            expected_min_counts={"dim_site; DROP TABLE dim_site": 1},
        )


def test_no_verify_false_in_scripts():
    """Audit and utility scripts must not disable TLS certificate verification."""
    for p in (PROJECT_ROOT / "scripts").rglob("*.py"):
        if "__pycache__" in p.parts:
            continue
        txt = p.read_text(encoding="utf-8", errors="replace")
        assert "verify=False" not in txt, f"Disabled TLS verification verify=False in {p}"


def test_prod_iam_mfa_federation_and_environment_isolation():
    """Verify PROD operator/readonly MFA condition supports federated sessions and dev/canary IAM scoping."""
    prod_vars = (PROJECT_ROOT / "infra/terraform/prod/variables.tf").read_text(encoding="utf-8")
    assert "trusted_operator_principal_arns" in prod_vars
    assert "trusted_readonly_principal_arns" in prod_vars
    assert "alltrue" in prod_vars
    assert '!can(regex("\\\\*", arn))' in prod_vars or "without wildcards" in prod_vars

    prod_iam = (PROJECT_ROOT / "infra/terraform/prod/iam.tf").read_text(encoding="utf-8")
    assert prod_iam.count("DenyDirectIAMUsersWithoutMFA") >= 2
    assert '"aws:PrincipalType"' in prod_iam
    assert '"aws:MultiFactorAuthPresent"' in prod_iam

    mod_iam = (PROJECT_ROOT / "infra/terraform/modules/iam/main.tf").read_text(encoding="utf-8")
    assert "secret:${var.project_name}/*-${var.environment}*" in mod_iam
    assert "table/${var.project_name}-*-${var.environment}" in mod_iam
    assert "function:${var.project_name}-*-${var.environment}" in mod_iam
    assert "job/${var.project_name}-*-${var.environment}" in mod_iam
    assert ":${var.project_name}-*-${var.environment}" in mod_iam
    assert "sns:${data.aws_region.current.region}:" not in mod_iam or "arn:aws:sns:${data.aws_region.current.region}:${data.aws_caller_identity.current.account_id}:${var.project_name}-*-${var.environment}" in mod_iam

    canary_iam = (PROJECT_ROOT / "infra/terraform/canary/iam.tf").read_text(encoding="utf-8")
    assert "glue_package.zip" not in canary_iam


def test_terraform_cmk_and_tls_parity():
    """Verify CMK encryption on DynamoDB/Lambda/CloudWatch/KMS policy and TLS enforcement on S3 module."""
    prod_ddb = (PROJECT_ROOT / "infra/terraform/prod/dynamodb.tf").read_text(encoding="utf-8")
    assert prod_ddb.count("server_side_encryption") >= 2
    assert "aws_kms_key.prod_key.arn" in prod_ddb

    mod_s3 = (PROJECT_ROOT / "infra/terraform/modules/s3/main.tf").read_text(encoding="utf-8")
    assert "aws_s3_bucket_policy" in mod_s3
    assert "DenyInsecureTransport" in mod_s3
    assert '"aws:SecureTransport"' in mod_s3

    mod_ddb = (PROJECT_ROOT / "infra/terraform/modules/dynamodb/main.tf").read_text(encoding="utf-8")
    assert mod_ddb.count("server_side_encryption") >= 2
    assert mod_ddb.count("point_in_time_recovery") >= 2

    mod_cw = (PROJECT_ROOT / "infra/terraform/modules/cloudwatch/main.tf").read_text(encoding="utf-8")
    assert mod_cw.count("kms_key_id        = var.kms_key_arn") >= 2

    mod_lambda = (PROJECT_ROOT / "infra/terraform/modules/lambda/main.tf").read_text(encoding="utf-8")
    assert "kms_key_arn      = var.kms_key_arn" in mod_lambda
    assert "ALERTS_TOPIC_ARN" in mod_lambda

    mod_kms = (PROJECT_ROOT / "infra/terraform/modules/kms/main.tf").read_text(encoding="utf-8")
    assert "AllowCloudWatchLogs" in mod_kms


def test_ci_and_cd_security_gates():
    """Verify CI runs container pytest + Trivy/Bandit/pip-audit and CD cannot auto-deploy on push."""
    import yaml

    ci_text = (PROJECT_ROOT / ".github/workflows/ci.yml").read_text(encoding="utf-8")
    assert "/app/glue" not in ci_text
    assert "/home/glue_user/workspace/glue" in ci_text
    assert "pytest tests/unit" in ci_text
    assert "aquasecurity/trivy-action" in ci_text
    assert "bandit" in ci_text
    assert "pip-audit" in ci_text

    cd_text = (PROJECT_ROOT / ".github/workflows/cd.yml").read_text(encoding="utf-8")
    assert "458563125213" not in cd_text
    assert "AWS_OIDC_DEPLOY_ROLE_ARN" in cd_text

    cd_doc = yaml.safe_load(cd_text)
    # PyYAML parses unquoted `on:` as boolean True
    triggers = cd_doc.get(True) or cd_doc.get("on") or {}
    assert "push" not in triggers, "CD workflow must not trigger automatically on push"
    assert "workflow_dispatch" in triggers
    assert "confirm_deployment" in triggers["workflow_dispatch"]["inputs"]
    deploy_job = cd_doc["jobs"]["deploy-platform-artifacts"]
    assert "confirm_deployment == 'DEPLOY'" in deploy_job.get("if", "")
    assert "development" in deploy_job.get("environment", "")
    assert "production" in deploy_job.get("environment", "")


def test_docker_copy_paths_and_recursive_exclusions():
    """Verify .dockerignore recursively excludes sensitive/binary files under infra/ and scripts/."""
    from pathlib import PurePosixPath

    dockerignore = (PROJECT_ROOT / ".dockerignore").read_text(encoding="utf-8")
    for pattern in (
        "**/.terraform",
        "**/*.tfstate",
        "**/*.tfstate.*",
        "**/tfplan*",
        "**/*.tfvars",
        "**/.env*",
        "**/*.pem",
        "**/*.key",
        "**/*.zip",
        "**/*.parquet",
        "**/*_audit_dump.json",
        "**/*_snapshot.json",
        "scripts/*.json",
        "**/secret_scan_results.json",
        "**/temp_spark_log*",
    ):
        assert pattern in dockerignore, f"Missing recursive .dockerignore pattern: {pattern}"

    # Verify non-secret template files remain allowed while sensitive files are ignored
    rules = [
        ln.strip()
        for ln in dockerignore.splitlines()
        if ln.strip() and not ln.strip().startswith("#")
    ]
    sensitive_candidates = [
        "infra/terraform/terraform.tfstate",
        "infra/terraform/prod/terraform.tfstate.backup",
        "infra/terraform/prod/terraform.tfvars",
        "infra/terraform/prod/tfplan_security_update",
        "infra/terraform/modules/lambda/lambda_bundle.zip",
        "scripts/deep_iam_audit_dump.json",
        "scripts/secret_scan_results.json",
        "scripts/dev_baseline_snapshot.json",
        "ingestion/.env",
        "certs/private.key",
    ]
    for candidate in sensitive_candidates:
        p = PurePosixPath(candidate)
        matched = any(
            p.match(rule) or (rule.startswith("**/") and p.match(rule[3:]))
            for rule in rules
            if not rule.startswith("!")
        )
        assert matched, f"Sensitive path {candidate} must be excluded by .dockerignore"

    dockerfile_glue = (PROJECT_ROOT / "Dockerfile.glue").read_text(encoding="utf-8")
    assert "USER root" not in dockerfile_glue
    assert "DISABLE_SSL" not in dockerfile_glue
    for needed in ("configs/", "orchestration/", "sql/", "scripts/", "infra/", ".github/workflows/"):
        assert needed in dockerfile_glue


def test_iam_trust_root_mfa_and_bidirectional_isolation():
    """Verify prod trust blocks Root/workload roles, preserves missing-MFA-key protection, and isolates envs."""
    prod_iam = (PROJECT_ROOT / "infra/terraform/prod/iam.tf").read_text(encoding="utf-8")
    assert prod_iam.count("DenyRootUserAssumeRole") >= 2
    assert prod_iam.count("DenyPlatformWorkloadRoles") >= 2
    assert prod_iam.count("DenyDirectIAMUsersWithoutMFA") >= 2
    assert '"aws:PrincipalType" = "Root"' in prod_iam
    assert '"aws:PrincipalType" = "User"' in prod_iam
    assert '"aws:MultiFactorAuthPresent" = "false"' in prod_iam

    prod_oidc = (PROJECT_ROOT / "infra/terraform/prod/oidc.tf").read_text(encoding="utf-8")
    assert 'variable "allow_branch_ref_oidc"' in prod_oidc
    assert "default     = false" in prod_oidc

    prod_s3 = (PROJECT_ROOT / "infra/terraform/prod/s3.tf").read_text(encoding="utf-8")
    assert "DenyNonProdRolePatternsFromProdS3" in prod_s3

    mod_iam = (PROJECT_ROOT / "infra/terraform/modules/iam/main.tf").read_text(encoding="utf-8")
    assert mod_iam.count("ExplicitDenyProdResources") >= 3
    assert "ExplicitDenyProdS3" in mod_iam


def test_cd_requires_exact_commit_ci_and_matches_terraform_glue_paths(tmp_path):
    """Verify CD enforces passing ci.yml for exact github.sha and stages flat Glue scripts matching Terraform."""
    import re
    import yaml
    from scripts.package_glue import GLUE_SCRIPT_S3_MAPPING, build_glue_artifacts

    cd_text = (PROJECT_ROOT / ".github/workflows/cd.yml").read_text(encoding="utf-8")
    cd_doc = yaml.safe_load(cd_text)
    perms = cd_doc.get("permissions", {})
    assert perms.get("actions") == "read"
    assert perms.get("checks") == "read"
    assert perms.get("id-token") == "write"

    assert "Verify CI passed for exact deployed commit" in cd_text
    assert "workflows/ci.yml/runs?head_sha=" in cd_text
    assert 'conclusion") != "success"' in cd_text
    assert "aws s3 cp glue/" not in cd_text
    assert "python scripts/package_glue.py" in cd_text
    assert "aws s3 cp dist/glue_scripts/ s3://${BUCKET}/scripts/glue/" in cd_text
    assert "aws s3 cp dist/glue_package.zip s3://${BUCKET}/scripts/glue/glue_package.zip" in cd_text

    # Reconstruct Terraform job names in prod/glue.tf, prod/maintenance.tf, and modules/glue/main.tf
    prod_glue = (PROJECT_ROOT / "infra/terraform/prod/glue.tf").read_text(encoding="utf-8")
    prod_maint = (PROJECT_ROOT / "infra/terraform/prod/maintenance.tf").read_text(encoding="utf-8")
    mod_glue = (PROJECT_ROOT / "infra/terraform/modules/glue/main.tf").read_text(encoding="utf-8")
    stage_prod = (PROJECT_ROOT / "scripts/stage_prod_artifacts.py").read_text(encoding="utf-8")

    staged_s3_keys = set(GLUE_SCRIPT_S3_MAPPING.values())
    for job in re.findall(r'"(0\d_[^"]+|1\d_[^"]+|dq_runner)"', prod_glue):
        expected_key = f"scripts/glue/{job}.py"
        assert expected_key in staged_s3_keys, f"Missing {expected_key} from package_glue mapping"
        assert expected_key in stage_prod, f"Missing {expected_key} from stage_prod_artifacts.py"

    for job in re.findall(r'"(0\d_[^"]+|1\d_[^"]+|dq_runner)"', mod_glue):
        expected_key = f"scripts/glue/{job}.py"
        assert expected_key in staged_s3_keys

    assert "scripts/glue/maintenance.py" in staged_s3_keys
    assert "scripts/glue/maintenance.py" in prod_maint
    assert "scripts/glue/maintenance.py" in stage_prod
    assert "scripts/glue/glue_package.zip" in prod_glue
    assert "scripts/glue/glue_package.zip" in prod_maint
    assert "scripts/glue/glue_package.zip" in mod_glue

    # Execute build_glue_artifacts against an isolated dist copy in tmp_path
    fake_root = tmp_path / "repo"
    import shutil
    shutil.copytree(PROJECT_ROOT / "glue", fake_root / "glue")
    zip_path, stage_dir = build_glue_artifacts(project_root=fake_root)
    assert zip_path.exists()
    staged_files = {p.name for p in stage_dir.glob("*.py")}
    assert staged_files == {Path(k).name for k in staged_s3_keys}


# ==============================================================================
# Code-Finalization Batch: Docs Redaction, safe_https_get, MD5, Deps & TF
# ==============================================================================

def test_docs_api_keys_redacted_without_deleting_files():
    """Identified documentation files must stay intact with API keys replaced by [REDACTED_API_KEY]."""
    import re

    doc_paths = [
        "docs/CHAT_TRANSCRIPT_EXPORT.md",
        "docs/development_journey_capture/transcript_chunks/chunk_04.txt",
        "docs/development_journey_capture_v2/transcript_chunks/chunk_04.txt",
        "docs/development_journey_capture_v2/agent_extracts/agent_04.md",
    ]
    key_context_re = re.compile(
        r"(?i)(?:NLR\s+API\s+Key|US\s+EIA\s+API\s+Key|api_key|api\s+key)\s*[:=]\s*[A-Za-z0-9]{20,}"
    )
    for rel in doc_paths:
        p = PROJECT_ROOT / rel
        if not p.exists():
            # Untracked docs might not exist in isolated CI checkouts; skip cleanly there
            continue
        text = p.read_text(encoding="utf-8")
        assert "[REDACTED_API_KEY]" in text, f"Expected [REDACTED_API_KEY] placeholder in {rel}"
        assert not key_context_re.search(text), f"Unredacted API key pattern found in {rel}"


def test_safe_https_get_validates_scheme_redirects_timeout_and_sanitizes_errors(monkeypatch):
    """safe_https_get must enforce HTTPS/allowlist, positive non-bool timeout, no redirects, and redacted errors."""
    import requests
    from ingestion.base_api_client import APIClientError, safe_https_get

    called = {"count": 0}

    def _never_called(*args, **kwargs):
        called["count"] += 1
        raise AssertionError("Network request must not be attempted for invalid URL or timeout")

    monkeypatch.setattr(requests, "get", _never_called)

    with pytest.raises(ValueError):
        safe_https_get("https://power.larc.nasa.gov/api", timeout=0)
    with pytest.raises(ValueError):
        safe_https_get("https://power.larc.nasa.gov/api", timeout=True)
    with pytest.raises(APIClientError):
        safe_https_get("http://power.larc.nasa.gov/api", allowed_host_suffixes=("power.larc.nasa.gov",))
    with pytest.raises(APIClientError):
        safe_https_get("file:///etc/passwd", allowed_host_suffixes=("power.larc.nasa.gov",))
    with pytest.raises(APIClientError):
        safe_https_get("https://evil.example/data", allowed_host_suffixes=("power.larc.nasa.gov",))
    assert called["count"] == 0

    # Redirects must be blocked with allow_redirects=False
    seen_kwargs = {}

    def _redirect_resp(url, **kwargs):
        seen_kwargs.update(kwargs)
        return type("Resp", (), {"status_code": 302, "headers": {"Location": "http://169.254.169.254/"}})()

    monkeypatch.setattr(requests, "get", _redirect_resp)
    with pytest.raises(APIClientError, match="redirect"):
        safe_https_get("https://power.larc.nasa.gov/api", allowed_host_suffixes=("power.larc.nasa.gov",), timeout=10)
    assert seen_kwargs.get("allow_redirects") is False
    assert seen_kwargs.get("timeout") == 10

    # Transport errors must scrub query credentials and explicit secrets
    secret_tok = "TOP_SECRET_API_KEY_999"

    def _boom(url, **kwargs):
        raise requests.exceptions.RequestException(
            f"Connection failed for https://api.eia.gov/v2/?api_key={secret_tok}&email=ops@example.com"
        )

    monkeypatch.setattr(requests, "get", _boom)
    with pytest.raises(APIClientError) as exc_info:
        safe_https_get(
            "https://api.eia.gov/v2/",
            allowed_host_suffixes=("api.eia.gov",),
            params={"api_key": secret_tok},
            extra_secrets=(secret_tok,),
            timeout=10,
        )
    assert secret_tok not in str(exc_info.value)


def test_scripts_outbound_requests_import_safely_and_block_redirects(monkeypatch):
    """ingest_prod_bootstrap_raw and verify_prod_credentials must import cleanly without AWS calls and enforce HTTPS."""
    import boto3
    import requests
    from scripts import ingest_prod_bootstrap_raw as boot_mod
    from scripts import verify_prod_credentials as cred_mod

    monkeypatch.setattr(boto3, "client", lambda *a, **kw: (_ for _ in ()).throw(AssertionError("No AWS calls on import")))

    # Verify fetch_nasa_power_payload blocks untrusted/HTTP URLs and redirects
    with pytest.raises(Exception):
        boot_mod.fetch_nasa_power_payload("http://power.larc.nasa.gov/api/test", timeout=10)

    monkeypatch.setattr(requests, "get", lambda *a, **kw: type("R", (), {"status_code": 301, "content": b""})())
    with pytest.raises(Exception):
        boot_mod.fetch_nasa_power_payload(timeout=10)

    # Verify probe_rest_endpoint handles 401 reachability cleanly while scrubbing secret errors
    monkeypatch.setattr(requests, "get", lambda *a, **kw: type("R", (), {"status_code": 401})())
    status, _, cls = cred_mod.probe_rest_endpoint("eia", "https://api.eia.gov/v2/", timeout=10)
    assert status == "PASS (ENDPOINT_REACHABLE)"
    assert cls == "PASS"

    leak = "SECRET_PROBE_LEAK_12345"
    monkeypatch.setattr(
        requests,
        "get",
        lambda *a, **kw: (_ for _ in ()).throw(RuntimeError(f"https://api.eia.gov/v2/?api_key={leak}")),
    )
    err_status, _, err_cls = cred_mod.probe_rest_endpoint("eia", "https://api.eia.gov/v2/", timeout=10)
    assert err_cls == "FAIL"
    assert leak not in err_status


def test_non_crypto_md5_usedforsecurity_false_preserves_digests():
    """MD5 helpers must set usedforsecurity=False and preserve exact byte-for-byte checksum compatibility."""
    import hashlib
    from glue.utils.dedup import hash_record_dict
    from glue.utils.scd2 import hash_tracked_columns
    from glue.utils.schema_utils import detect_schema_version

    rec = {"site_id": "2105", "power_kw": 42.5, "extra": None}
    expected_dedup = hashlib.md5("2105||42.5||".encode("utf-8"), usedforsecurity=False).hexdigest()
    assert hash_record_dict(rec, ["site_id", "power_kw", "extra"]) == expected_dedup

    expected_scd2 = hashlib.md5("100.0||Mono-Si||__NULL__".encode("utf-8"), usedforsecurity=False).hexdigest()
    assert hash_tracked_columns({"a": 100.0, "b": "Mono-Si", "c": None}, ["a", "b", "c"]) == expected_scd2

    expected_schema = "v_" + hashlib.md5("a|b|c".encode("utf-8"), usedforsecurity=False).hexdigest()[:8]
    assert detect_schema_version(["c", "a", "b"]) == expected_schema

    for rel in ("glue/utils/dedup.py", "glue/utils/scd2.py", "glue/utils/schema_utils.py"):
        src = (PROJECT_ROOT / rel).read_text(encoding="utf-8")
        assert "usedforsecurity=False" in src


def test_dependency_pins_and_small_terraform_hardening():
    """Verify patched dependency manifests and small Terraform hardening fixes without lifecycle/identity drift."""
    lambda_reqs = (PROJECT_ROOT / "requirements-lambda.txt").read_text(encoding="utf-8")
    assert "certifi==2026.10.23" in lambda_reqs

    glue_reqs = (PROJECT_ROOT / "docker/requirements-glue.txt").read_text(encoding="utf-8")
    for expected in ("requests==2.34.2", "certifi==2026.10.23", "pytest==9.0.3", "pytest-mock==3.15.1", "boto3==1.35.99", "botocore==1.35.99"):
        assert expected in glue_reqs

    root_reqs = (PROJECT_ROOT / "requirements.txt").read_text(encoding="utf-8")
    for expected in ("requests>=2.34.2", "certifi>=2026.10.23", "pytest>=9.0.3", "pytest-mock>=3.15.1"):
        assert expected in root_reqs

    boot_tf = (PROJECT_ROOT / "infra/terraform/bootstrap/main.tf").read_text(encoding="utf-8")
    assert "EnableIAMUserPermissions" in boot_tf
    assert "aws_s3_bucket_lifecycle_configuration" not in boot_tf

    canary_tf = (PROJECT_ROOT / "infra/terraform/canary/lambda.tf").read_text(encoding="utf-8")
    assert "kms_key_arn   = var.kms_key_arn" in canary_tf

    providers_tf = (PROJECT_ROOT / "infra/terraform/providers.tf").read_text(encoding="utf-8")
    variables_tf = (PROJECT_ROOT / "infra/terraform/variables.tf").read_text(encoding="utf-8")
    assert "merge(var.tags," in providers_tf
    assert 'variable "tags"' in variables_tf


def test_workflows_sha_pinned_and_docker_digests_pinned():
    """All GitHub Actions in ci.yml/cd.yml must use 40-char commit SHAs and Dockerfiles must pin base digests."""
    import re

    uses_re = re.compile(r"uses:\s*([^\s#]+)")
    sha_pin_re = re.compile(r"^[^@]+@[0-9a-f]{40}$")
    for wf in (".github/workflows/ci.yml", ".github/workflows/cd.yml"):
        txt = (PROJECT_ROOT / wf).read_text(encoding="utf-8")
        assert "TODO(pin-sha)" not in txt
        matches = uses_re.findall(txt)
        assert matches, f"No action uses found in {wf}"
        for target in matches:
            assert sha_pin_re.match(target), f"Unpinned GitHub Action ref in {wf}: {target}"

    cd_txt = (PROJECT_ROOT / ".github/workflows/cd.yml").read_text(encoding="utf-8")
    assert "head_repository" in cd_txt
    assert "workflow_dispatch" in cd_txt
    assert "requirements-lambda.txt" in cd_txt

    ci_txt = (PROJECT_ROOT / ".github/workflows/ci.yml").read_text(encoding="utf-8")
    assert "infra/terraform/canary" in ci_txt

    for df in ("Dockerfile.glue", "docker/Dockerfile"):
        txt = (PROJECT_ROOT / df).read_text(encoding="utf-8")
        assert "glue_libs_4.0.0_image_01@sha256:" in txt
    assert "requirements-glue.txt" in (PROJECT_ROOT / "Dockerfile.glue").read_text(encoding="utf-8")


def test_prod_iam_no_root_fallback_and_missing_config_blocks():
    """PROD operator/readonly roles must never fall back to account root and must block empty principal ARNs."""
    prod_iam = (PROJECT_ROOT / "infra/terraform/prod/iam.tf").read_text(encoding="utf-8")
    assert "AllowTrustedOperatorPrincipalsOrAccount" not in prod_iam
    assert "AllowTrustedReadOnlyPrincipalsOrAccount" not in prod_iam
    assert 'AWS = var.trusted_operator_principal_arns' in prod_iam
    assert 'AWS = var.trusted_readonly_principal_arns' in prod_iam
    assert "length(var.trusted_operator_principal_arns) > 0" in prod_iam
    assert "length(var.trusted_readonly_principal_arns) > 0" in prod_iam

    mod_oidc = (PROJECT_ROOT / "infra/terraform/modules/iam/oidc.tf").read_text(encoding="utf-8")
    assert 'variable "allow_branch_ref_oidc"' in mod_oidc
    assert "default     = false" in mod_oidc

    prod_lambda = (PROJECT_ROOT / "infra/terraform/prod/lambda.tf").read_text(encoding="utf-8")
    assert "trimspace(var.nrel_api_email) != \"\"" in prod_lambda

    prod_sns = (PROJECT_ROOT / "infra/terraform/prod/sns.tf").read_text(encoding="utf-8")
    assert "Refusing to subscribe placeholder/internal alert_email" in prod_sns


def test_glue_sec_config_log_retention_and_scheduler_cmk():
    """Verify CMK Glue security configs, 365-day log retention, Scheduler CMK, and module versions.tf."""
    for rel in (
        "infra/terraform/prod/glue.tf",
        "infra/terraform/modules/glue/main.tf",
        "infra/terraform/canary/glue.tf",
    ):
        txt = (PROJECT_ROOT / rel).read_text(encoding="utf-8")
        assert "aws_glue_security_configuration" in txt
        assert "security_configuration =" in txt or "security_configuration=" in txt

    for rel in (
        "infra/terraform/prod/cloudwatch.tf",
        "infra/terraform/prod/codebuild.tf",
        "infra/terraform/prod/maintenance.tf",
        "infra/terraform/modules/cloudwatch/main.tf",
        "infra/terraform/modules/codebuild/main.tf",
    ):
        txt = (PROJECT_ROOT / rel).read_text(encoding="utf-8")
        assert "retention_in_days = 365" in txt

    sched_tf = (PROJECT_ROOT / "infra/terraform/prod/eventbridge_scheduler.tf").read_text(encoding="utf-8")
    assert sched_tf.count("kms_key_arn                  = aws_kms_key.prod_key.arn") == 4

    mod_dirs = [p for p in (PROJECT_ROOT / "infra/terraform/modules").iterdir() if p.is_dir()]
    assert len(mod_dirs) == 14
    for d in mod_dirs:
        assert (d / "versions.tf").exists(), f"Missing versions.tf in module {d.name}"


def test_lambda_packager_enforces_pin_verification(tmp_path):
    """package_lambdas.py must reject stale dependency pins cleanly unless skipped."""
    from scripts.package_lambdas import _verify_staged_dependency_versions

    fake_sp = tmp_path / "site-packages"
    dist = fake_sp / "certifi-2026.7.22.dist-info"
    dist.mkdir(parents=True)
    (dist / "METADATA").write_text("Metadata-Version: 2.1\nName: certifi\nVersion: 2026.7.22\n", encoding="utf-8")

    with pytest.raises(RuntimeError, match="certifi"):
        _verify_staged_dependency_versions(fake_sp, {"certifi": "2026.10.23"})


def test_canary_glue_bundle_and_secret_preservation_contracts(tmp_path):
    """Canary Glue package must stay synced with patched glue/, and SEC-09 plan must prohibit secret rotation/overwrite."""
    import hashlib
    import shutil
    from scripts.package_glue import build_glue_artifacts

    fake_root = tmp_path / "repo"
    shutil.copytree(PROJECT_ROOT / "glue", fake_root / "glue")
    zip_path, _ = build_glue_artifacts(project_root=fake_root)
    canary_zip = fake_root / "dist" / "glue_package_canary.zip"
    assert canary_zip.exists(), "build_glue_artifacts must rebuild dist/glue_package_canary.zip for canary TF"
    assert hashlib.sha256(canary_zip.read_bytes()).hexdigest() == hashlib.sha256(zip_path.read_bytes()).hexdigest()

    plan_path = PROJECT_ROOT / "docs/infrastructure/TERRAFORM_SECRET_LIFECYCLE_TRANSITION_PLAN.md"
    if plan_path.exists():
        plan_txt = plan_path.read_text(encoding="utf-8")
        assert "PROHIBITED ACTIONS" in plan_txt
        assert "Do **not** rotate external API keys or Redshift passwords" in plan_txt
        assert "Do **not** re-seed, overwrite, or mutate existing AWS Secrets Manager values" in plan_txt


def test_aligned_spark_delta_and_persisted_lockfiles():
    """Root Spark/Delta pins and all 3 build lockfiles must stay target-aligned and wired into build definitions."""
    from glue.utils.spark_session import _delta_package_for_spark

    assert _delta_package_for_spark("3.3.0") == "io.delta:delta-core_2.12:2.3.0"
    assert _delta_package_for_spark("3.5.9") == "io.delta:delta-spark_2.12:3.3.2"

    root_reqs = (PROJECT_ROOT / "requirements.txt").read_text(encoding="utf-8")
    for expected in ("pyspark==3.5.9", "delta-spark==3.3.2", "boto3==1.35.99", "pandas==2.1.4", "numpy==1.26.4"):
        assert expected in root_reqs

    for lock_rel in ("requirements-lambda.lock.txt", "docker/requirements-glue.lock.txt", "requirements.lock.txt"):
        lines = [
            ln.strip()
            for ln in (PROJECT_ROOT / lock_rel).read_text(encoding="utf-8").splitlines()
            if ln.strip() and not ln.strip().startswith("#")
        ]
        assert lines, f"Lockfile is empty: {lock_rel}"
        assert all("==" in ln for ln in lines), f"Unpinned entry in {lock_rel}"

    assert "requirements-glue.lock.txt" in (PROJECT_ROOT / "Dockerfile.glue").read_text(encoding="utf-8")
    assert "requirements-glue.lock.txt" in (PROJECT_ROOT / "docker/Dockerfile").read_text(encoding="utf-8")
    ci_txt = (PROJECT_ROOT / ".github/workflows/ci.yml").read_text(encoding="utf-8")
    assert "requirements.lock.txt" in ci_txt
    assert "docker/requirements-glue.lock.txt" in ci_txt
    assert "requirements-lambda.lock.txt" in ci_txt
    assert "requirements-lambda.lock.txt" in (PROJECT_ROOT / ".github/workflows/cd.yml").read_text(encoding="utf-8")
    assert "docker/requirements-glue.lock.txt" in (PROJECT_ROOT / "buildspec.yml").read_text(encoding="utf-8")

    from scripts.package_cloud_source_bundle import INCLUDED_ROOT_FILES
    assert "requirements.lock.txt" in INCLUDED_ROOT_FILES
    assert "requirements-lambda.lock.txt" in INCLUDED_ROOT_FILES


