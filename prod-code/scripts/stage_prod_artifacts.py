"""Stage Glue job scripts, package bundles, and CodeBuild source to PROD S3 bucket.

All objects are encrypted with customer-managed PROD KMS key: alias/solar-fleet-key-prod.
"""
import os
import boto3

REGION = "us-east-1"
PROD_BUCKET = "solar-fleet-data-prod-213d3bb7"
PROD_KMS_KEY = "alias/solar-fleet-key-prod"

s3 = boto3.client("s3", region_name=REGION)

scripts_mapping = {
    "glue/bronze/01_bronze_pvdaq.py": "scripts/glue/01_bronze_pvdaq.py",
    "glue/bronze/02_bronze_nsrdb.py": "scripts/glue/02_bronze_nsrdb.py",
    "glue/bronze/03_bronze_nasa_power.py": "scripts/glue/03_bronze_nasa_power.py",
    "glue/bronze/04_bronze_eia.py": "scripts/glue/04_bronze_eia.py",
    "glue/silver/05_silver_standardize.py": "scripts/glue/05_silver_standardize.py",
    "glue/silver/06_silver_deduplicate.py": "scripts/glue/06_silver_deduplicate.py",
    "glue/silver/07_silver_enrich.py": "scripts/glue/07_silver_enrich.py",
    "glue/gold/08_gold_dimensions.py": "scripts/glue/08_gold_dimensions.py",
    "glue/gold/09_gold_generation.py": "scripts/glue/09_gold_generation.py",
    "glue/gold/10_gold_energy_loss.py": "scripts/glue/10_gold_energy_loss.py",
    "glue/gold/11_gold_daily_metrics.py": "scripts/glue/11_gold_daily_metrics.py",
    "glue/gold/12_publish_redshift.py": "scripts/glue/12_publish_redshift.py",
    "glue/dq/dq_runner.py": "scripts/glue/dq_runner.py",
    "glue/maintenance.py": "scripts/glue/maintenance.py",
    "dist/glue_package.zip": "scripts/glue/glue_package.zip",
    "dist/source_bundle.zip": "builds/source/source_bundle.zip"
}

print(f"Staging artifacts to s3://{PROD_BUCKET}/ with KMS key {PROD_KMS_KEY}...")

for local_path, s3_key in scripts_mapping.items():
    if not os.path.exists(local_path):
        raise FileNotFoundError(f"Local file {local_path} not found!")
    
    size_kb = os.path.getsize(local_path) / 1024
    print(f"  Uploading {local_path} ({size_kb:.1f} KB) -> s3://{PROD_BUCKET}/{s3_key} ...")
    s3.upload_file(
        Filename=local_path,
        Bucket=PROD_BUCKET,
        Key=s3_key,
        ExtraArgs={
            "ServerSideEncryption": "aws:kms",
            "SSEKMSKeyId": PROD_KMS_KEY
        }
    )

print("\nSUCCESS: All 13 Glue scripts, glue_package.zip, and source_bundle.zip staged successfully!")
