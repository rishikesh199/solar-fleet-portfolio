"""S3 utility functions."""
import logging
import boto3
try:
    from pyspark.sql import DataFrame
except ImportError:
    DataFrame = None

logger = logging.getLogger(__name__)

def write_delta(df: DataFrame, path: str, mode: str = "append", partition_cols: list = None):
    """Write DataFrame to S3 (Delta format)."""
    try:
        writer = df.write.format("delta").mode(mode)
        if partition_cols:
            writer = writer.partitionBy(*partition_cols)
        writer.save(path)
    except Exception as e:
        logger.error(f"Failed to write delta table to {path}: {e}")
        raise

def read_delta(spark, path: str) -> DataFrame:
    """Read Delta table from S3."""
    return spark.read.format("delta").load(path)

def list_s3_objects(bucket: str, prefix: str) -> list:
    """List S3 objects by prefix."""
    s3 = boto3.client("s3")
    paginator = s3.get_paginator("list_objects_v2")
    pages = paginator.paginate(Bucket=bucket, Prefix=prefix)
    
    objects = []
    for page in pages:
        if "Contents" in page:
            for obj in page["Contents"]:
                objects.append(obj["Key"])
    return objects

class S3PathBuilder:
    """S3 path builder class."""
    @staticmethod
    def build_partition_path(base_path: str, source: str, year: str, month: str, day: str) -> str:
        """Build partition-aware paths: raw/{source}/year={year}/month={month}/day={day}/"""
        base = base_path.rstrip("/")
        return f"{base}/raw/{source}/year={year}/month={month}/day={day}/"


def generate_redshift_manifest(s3_client, bucket: str, table_name: str, file_keys: list, run_id: str) -> str:
    """Generate and upload an immutable run-specific Redshift COPY manifest file for pure Parquet files."""
    import json
    entries = []
    for k in file_keys:
        entry = {"url": f"s3://{bucket}/{k}", "mandatory": True}
        try:
            head = s3_client.head_object(Bucket=bucket, Key=k)
            length = head.get("ContentLength") if isinstance(head, dict) else getattr(head, "ContentLength", None)
            if isinstance(length, (int, float)):
                entry["meta"] = {
                    "content_length": int(length),
                    "content_length_in_bytes": int(length)
                }
        except Exception:
            pass
        entries.append(entry)

    manifest_doc = {"entries": entries}
    run_manifest_key = f"gold/published/{table_name}/run_{run_id}/manifest.json"
    latest_manifest_key = f"gold/published/{table_name}/manifest.json"

    body_bytes = json.dumps(manifest_doc, indent=2).encode("utf-8")

    s3_client.put_object(
        Bucket=bucket,
        Key=run_manifest_key,
        Body=body_bytes,
        ContentType="application/json"
    )

    s3_client.put_object(
        Bucket=bucket,
        Key=latest_manifest_key,
        Body=body_bytes,
        ContentType="application/json"
    )
    return run_manifest_key
