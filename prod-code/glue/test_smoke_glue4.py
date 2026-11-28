"""Dedicated AWS Glue 4.0 Cloud Smoke Test.

Validates managed Glue 4.0 PySpark environment in AWS Cloud:
- PySpark 3.3.0 runtime and GlueContext initialization
- Delta Lake write & read operations on KMS-encrypted S3
- Aggregations and DataFrame transformations
- Cleans up isolated temporary prefix on completion
"""
import sys
from datetime import datetime, timezone
from awsglue.utils import getResolvedOptions
from awsglue.context import GlueContext
from pyspark.context import SparkContext
from pyspark.sql import SparkSession
from pyspark.sql.types import (
    StructType, StructField, StringType, DoubleType, IntegerType, TimestampType
)
import boto3

# Parse Glue arguments
args = getResolvedOptions(
    sys.argv,
    ["JOB_NAME", "environment", "data_lake_bucket"]
)

job_name = args["JOB_NAME"]
env = args["environment"]
bucket = args["data_lake_bucket"]

print(f"=== GLUE 4.0 MANAGED SMOKE TEST INITIALIZATION ===")
print(f"Job Name: {job_name}")
print(f"Environment: {env}")
print(f"Data Lake Bucket: {bucket}")
print(f"Execution Time UTC: {datetime.now(timezone.utc).isoformat()}")

# Initialize Spark & Glue Context with Delta support
sc = SparkContext.getOrCreate()
glueContext = GlueContext(sc)
spark = glueContext.spark_session

print(f"Spark Version: {spark.version}")
print(f"Application ID: {sc.applicationId}")

# Isolated S3 prefix for smoke test
smoke_prefix = "test_smoke_glue4/data"
smoke_s3_path = f"s3://{bucket}/{smoke_prefix}"

# Create test DataFrame schema
schema = StructType([
    StructField("test_id", StringType(), False),
    StructField("site_id", IntegerType(), False),
    StructField("power_kw", DoubleType(), True),
    StructField("irradiance_wm2", DoubleType(), True),
    StructField("timestamp_utc", TimestampType(), False)
])

# Create synthetic validation records
now_utc = datetime.now(timezone.utc)
records = [
    ("test-001", 10, 1250.5, 820.0, now_utc),
    ("test-002", 10, 1260.0, 830.0, now_utc),
    ("test-003", 20, 950.0, 750.0, now_utc),
    ("test-004", 20, 960.5, 755.0, now_utc),
    ("test-005", 30, 2100.0, 900.0, now_utc),
]

df = spark.createDataFrame(records, schema=schema)
print(f"Created in-memory validation DataFrame: {df.count()} rows")

# Write to S3 using Delta Lake format
print(f"Writing to KMS-encrypted S3 path: {smoke_s3_path} ...")
df.write.format("delta").mode("overwrite").save(smoke_s3_path)
print("Delta write succeeded.")

# Read back from Delta Lake
print(f"Reading back from Delta table at: {smoke_s3_path} ...")
read_df = spark.read.format("delta").load(smoke_s3_path)
read_count = read_df.count()
assert read_count == 5, f"Expected 5 records, read {read_count}"
print(f"Verification read succeeded: exactly {read_count} rows verified.")

# Perform aggregation test
print("Executing aggregation test across sites...")
agg_df = read_df.groupBy("site_id").agg(
    {"power_kw": "avg", "irradiance_wm2": "avg"}
).collect()

for row in agg_df:
    print(f"  Site {row['site_id']}: avg_power={row['avg(power_kw)']}, avg_irr={row['avg(irradiance_wm2)']}")

# Clean up isolated smoke test objects in S3
print(f"Cleaning up isolated smoke test prefix in S3: s3://{bucket}/test_smoke_glue4/ ...")
s3 = boto3.client("s3")
paginator = s3.get_paginator("list_objects_v2")
pages = paginator.paginate(Bucket=bucket, Prefix="test_smoke_glue4/")
deleted = 0
for page in pages:
    objects = [{"Key": obj["Key"]} for obj in page.get("Contents", [])]
    if objects:
        s3.delete_objects(Bucket=bucket, Delete={"Objects": objects})
        deleted += len(objects)

print(f"Cleaned up {deleted} temporary smoke test objects from S3.")
print("=== GLUE 4.0 MANAGED SMOKE TEST COMPLETED SUCCESSFULLY ===")
