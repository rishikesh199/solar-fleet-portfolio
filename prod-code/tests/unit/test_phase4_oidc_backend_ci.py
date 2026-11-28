"""Phase 4 tests: Hardened GitHub OIDC, Terraform remote backend/bootstrap, scheduler sync, and CI/CD gates."""
from pathlib import Path


def test_oidc_rejects_wildcard_repo_and_handles_missing_provider():
    """Both module and prod OIDC configurations must forbid wildcard repos and support provider creation."""
    for oidc_path in [
        Path("infra/terraform/modules/iam/oidc.tf"),
        Path("infra/terraform/prod/oidc.tf"),
    ]:
        txt = oidc_path.read_text(encoding="utf-8")
        assert 'default     = "*"' not in txt, f"Forbidden wildcard default found in {oidc_path}"
        assert 'repo:${var.github_repository}:*' not in txt, f"Over-broad wildcard repo:* found in {oidc_path}"
        assert "aws_iam_openid_connect_provider" in txt
        assert "lifecycle {" in txt and "precondition" in txt
        assert "refs/heads/${var.github_allowed_branch}" in txt
        assert "environment:${var.github_allowed_environment}" in txt
        assert "s3:ListAllMyBuckets" in txt


def test_remote_state_bootstrap_and_backend_template_enforce_encryption_and_locking():
    """Remote backend template and bootstrap stack must configure KMS encryption, versioning, TLS, and DynamoDB lock."""
    boot = Path("infra/terraform/bootstrap/main.tf").read_text(encoding="utf-8")
    assert "aws_s3_bucket_versioning" in boot
    assert "aws_s3_bucket_public_access_block" in boot
    assert "DenyInsecureTransport" in boot
    assert 'sse_algorithm     = "aws:kms"' in boot
    assert "aws_dynamodb_table" in boot
    assert 'hash_key     = "LockID"' in boot
    assert "point_in_time_recovery" in boot

    backend_ex = Path("infra/terraform/prod/backend.hcl.example").read_text(encoding="utf-8")
    assert "encrypt        = true" in backend_ex
    assert 'dynamodb_table = "solar-fleet-terraform-locks"' in backend_ex
    assert 'key            = "prod/terraform.tfstate"' in backend_ex


def test_eventbridge_scheduler_codifies_all_four_live_schedules():
    """All 4 prod EventBridge Scheduler schedules (including api_preflight) and Lambda invoke permission exist in IaC."""
    sched = Path("infra/terraform/prod/eventbridge_scheduler.tf").read_text(encoding="utf-8")
    for res_name in ("daily_pipeline", "weekly_maintenance", "annual_nsrdb", "api_preflight"):
        assert f'resource "aws_scheduler_schedule" "{res_name}"' in sched
    assert '"lambda:InvokeFunction"' in sched
    assert 'aws_lambda_function.ingestion["config-validator"].arn' in sched


def test_ci_cd_hardening_enforces_blocking_scans_docker_and_safe_cd():
    """CI must fail on CRITICAL/HIGH Trivy findings, run containerized checks, and CD must guard concurrency/wait."""
    ci = Path(".github/workflows/ci.yml").read_text(encoding="utf-8")
    assert "exit-code: '1'" in ci
    assert "exit-code: '0'" not in ci
    assert "docker-container-tests" in ci
    assert "Dockerfile.glue" in ci
    assert "infra/terraform/prod" in ci
    assert "infra/terraform/bootstrap" in ci
    assert "solar_fleet_pipeline.asl.json" in ci

    cd = Path(".github/workflows/cd.yml").read_text(encoding="utf-8")
    assert "concurrency:" in cd
    assert "aws lambda wait function-updated" in cd
    assert '[ "${BUCKET}" = "None" ]' in cd
