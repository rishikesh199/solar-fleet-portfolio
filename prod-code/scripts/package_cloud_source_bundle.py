"""Package platform source tree and stage to encrypted S3 prefix for AWS CodeBuild.

Excludes:
- .venv, virtual environments, pycache
- Git metadata (.git, .github)
- Credentials, secrets, tfstate, private keys
- Benchmark data, datasets, metrics directories
- Local temporary logs and test caches
"""
import os
import sys
import zipfile
import subprocess
try:
    import boto3
except ImportError:
    boto3 = None

PROJECT_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
BUCKET_NAME = "solar-fleet-data-dev-dce2bda6"
S3_KEY = "builds/source/source_bundle.zip"
LOCAL_ZIP = os.path.join(PROJECT_ROOT, "dist", "source_bundle.zip")

from pathlib import Path

EXCLUDE_DIRS = {
    ".git", ".github", ".venv", ".pytest_cache", "__pycache__",
    "metrics_100gb_final", "temp_metrics_100gb", "dist",
    ".terraform", "terraform.tfstate.d"
}

EXCLUDE_EXTS = {
    ".pyc", ".pyo", ".pyd", ".tfstate", ".tfstate.backup", ".log",
    ".tfvars", ".pem", ".key", ".zip", ".parquet"
}

EXCLUDE_FILES = {
    ".env", "terraform.tfstate", "terraform.tfstate.backup",
    "secret_scan_results.json"
}


def is_excluded_bundle_path(rel_path: str) -> bool:
    """Return True if repository-relative path contains sensitive/binary files excluded from cloud source bundles."""
    p = Path(rel_path)
    if any(part in EXCLUDE_DIRS for part in p.parts):
        return True
    name = p.name
    lower_name = name.lower()
    if lower_name.startswith(("tfplan", ".env.", "temp_spark_log")) or ".tfstate." in lower_name:
        return True
    if lower_name.endswith("_audit_dump.json") or name in EXCLUDE_FILES:
        return True
    if p.parts[:1] == ("scripts",) and p.suffix.lower() == ".json":
        return True
    if p.suffix.lower() in EXCLUDE_EXTS:
        return True
    return False

INCLUDED_ROOT_DIRS = [
    "docker", "glue", "ingestion", "schemas", "configs", "tests", "scripts",
    "sql", "orchestration", "infra"
]

INCLUDED_ROOT_FILES = [
    ".dockerignore",
    ".gitignore",
    "Dockerfile.glue",
    "buildspec.yml",
    "docker-compose.yml",
    "pytest.ini",
    "requirements-lambda.lock.txt",
    "requirements-lambda.txt",
    "requirements.lock.txt",
    "requirements.txt",
]

INCLUDED_WORKFLOW_FILES = [
    ".github/workflows/ci.yml",
    ".github/workflows/cd.yml",
]


def create_source_bundle():
    os.makedirs(os.path.dirname(LOCAL_ZIP), exist_ok=True)
    if os.path.exists(LOCAL_ZIP):
        os.remove(LOCAL_ZIP)
    print(f"Creating source bundle at: {LOCAL_ZIP}")

    file_count = 0
    with zipfile.ZipFile(LOCAL_ZIP, "w", zipfile.ZIP_DEFLATED) as zf:
        # Add root files
        for rf in sorted(INCLUDED_ROOT_FILES):
            rf_path = os.path.join(PROJECT_ROOT, rf)
            if os.path.exists(rf_path):
                zf.write(rf_path, rf)
                file_count += 1
                print(f"  Added: {rf}")

        # Add safe workflow definitions explicitly without including other .github metadata
        for wf in sorted(INCLUDED_WORKFLOW_FILES):
            wf_path = os.path.join(PROJECT_ROOT, wf)
            if os.path.exists(wf_path):
                zf.write(wf_path, wf)
                file_count += 1
                print(f"  Added: {wf}")

        # Add included directories recursively (excluding tfvars, tfstate, tfplan, zips, and dumps)
        for rdir in sorted(INCLUDED_ROOT_DIRS):
            rdir_path = os.path.join(PROJECT_ROOT, rdir)
            if not os.path.exists(rdir_path):
                continue
            for root, dirs, files in os.walk(rdir_path):
                # Filter out excluded directories in-place deterministically
                dirs[:] = sorted([d for d in dirs if d not in EXCLUDE_DIRS])
                for f in sorted(files):
                    full_p = os.path.join(root, f)
                    arc_p = os.path.relpath(full_p, PROJECT_ROOT).replace("\\", "/")
                    if is_excluded_bundle_path(arc_p):
                        continue
                    zf.write(full_p, arc_p)
                    file_count += 1

    size_kb = os.path.getsize(LOCAL_ZIP) / 1024
    print(f"\nSource bundle created successfully: {file_count} files, {size_kb:.1f} KB")


def upload_to_s3(bucket_name: str = BUCKET_NAME, kms_key_id: str = "alias/solar-fleet-key-dev"):
    print(f"\nUploading source bundle to s3://{bucket_name}/{S3_KEY} ...")
    if boto3 is not None:
        s3 = boto3.client("s3", region_name="us-east-1")
        s3.upload_file(
            LOCAL_ZIP,
            bucket_name,
            S3_KEY,
            ExtraArgs={
                "ServerSideEncryption": "aws:kms",
                "SSEKMSKeyId": kms_key_id
            }
        )
    else:
        cmd = [
            "aws", "s3", "cp", LOCAL_ZIP, f"s3://{bucket_name}/{S3_KEY}",
            "--sse", "aws:kms", "--sse-kms-key-id", kms_key_id,
            "--region", "us-east-1"
        ]
        subprocess.run(cmd, check=True)
    print("Upload complete with KMS customer-managed key encryption.")


if __name__ == "__main__":
    import argparse
    parser = argparse.ArgumentParser(description="Build local source bundle archive (opt-in S3 upload).")
    parser.add_argument("--upload", action="store_true", help="Upload built archive to S3 bucket")
    parser.add_argument("--bucket", default=os.environ.get("SOURCE_BUNDLE_BUCKET", BUCKET_NAME))
    parser.add_argument("--kms-key-id", default=os.environ.get("SOURCE_BUNDLE_KMS_KEY_ID", "alias/solar-fleet-key-dev"))
    args = parser.parse_args()

    create_source_bundle()
    if args.upload:
        upload_to_s3(bucket_name=args.bucket, kms_key_id=args.kms_key_id)
