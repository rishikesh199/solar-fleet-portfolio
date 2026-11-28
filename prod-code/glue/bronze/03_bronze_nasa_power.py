"""Bronze ingestion job for NASA POWER meteorology data."""
import json
import logging
import sys
import uuid
from typing import List, Dict, Any, Tuple

try:
    import pyspark.sql.functions as F
    from pyspark.context import SparkContext
    from pyspark.sql.types import (
        StructType, StructField, StringType, DoubleType, IntegerType, TimestampType
    )
    from awsglue.context import GlueContext
    from awsglue.job import Job
    from awsglue.utils import getResolvedOptions
    from delta.tables import DeltaTable
    HAS_PYSPARK = True
except ImportError:
    F = None
    SparkContext = None
    StructType = StructField = StringType = DoubleType = IntegerType = TimestampType = None
    GlueContext = Job = getResolvedOptions = DeltaTable = None
    HAS_PYSPARK = False

from glue.utils.audit import AuditLogger

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)


def parse_nasa_geojson(json_text: str) -> List[Dict[str, Any]]:
    """Parse nested NASA POWER Feature JSON into flat hourly records.
    
    Inspects header for time_standard:
    - If 'UTC', preserves timestamps directly.
    - If 'LST', converts Local Standard Time (HST for Maui) to UTC by adding 10 hours.
    """
    if not json_text or not json_text.strip():
        return []
    
    try:
        data = json.loads(json_text)
    except Exception:
        return []

    header = data.get("header", {})
    time_standard = str(header.get("time_standard", "UTC")).upper()

    coords = data.get("geometry", {}).get("coordinates", [0.0, 0.0])
    lon = float(coords[0]) if len(coords) > 0 else 0.0
    lat = float(coords[1]) if len(coords) > 1 else 0.0

    params = data.get("properties", {}).get("parameter", {})
    if not params:
        return []

    all_timestamps = set()
    for param_data in params.values():
        if isinstance(param_data, dict):
            all_timestamps.update(param_data.keys())

    from datetime import datetime, timedelta

    rows: List[Dict[str, Any]] = []
    for ts in sorted(all_timestamps):
        ts_str = str(ts)
        # Handle time-standard conversion if historical LST file is loaded
        if time_standard == "LST" and len(ts_str) >= 10:
            try:
                dt_lst = datetime.strptime(ts_str[:10], "%Y%m%d%H")
                # Maui is Hawaii Standard Time (HST), fixed UTC-10 (no DST)
                dt_utc = dt_lst + timedelta(hours=10)
                norm_ts = dt_utc.strftime("%Y%m%d%H")
            except Exception:
                norm_ts = ts_str
        else:
            norm_ts = ts_str

        row = {
            "latitude": lat,
            "longitude": lon,
            "raw_timestamp": norm_ts,
            "t2m": float(params.get("T2M", {}).get(ts)) if "T2M" in params and ts in params["T2M"] else None,
            "allsky_sfc_sw_dwn": float(params.get("ALLSKY_SFC_SW_DWN", {}).get(ts)) if "ALLSKY_SFC_SW_DWN" in params and ts in params["ALLSKY_SFC_SW_DWN"] else None,
            "clrsky_sfc_sw_dwn": float(params.get("CLRSKY_SFC_SW_DWN", {}).get(ts)) if "CLRSKY_SFC_SW_DWN" in params and ts in params["CLRSKY_SFC_SW_DWN"] else None,
            "ws2m": float(params.get("WS2M", {}).get(ts)) if "WS2M" in params and ts in params["WS2M"] else None,
            "ws10m": float(params.get("WS10M", {}).get(ts)) if "WS10M" in params and ts in params["WS10M"] else None,
            "wd2m": float(params.get("WD2M", {}).get(ts)) if "WD2M" in params and ts in params["WD2M"] else None,
            "rh2m": float(params.get("RH2M", {}).get(ts)) if "RH2M" in params and ts in params["RH2M"] else None,
            "prectotcorr": float(params.get("PRECTOTCORR", {}).get(ts)) if "PRECTOTCORR" in params and ts in params["PRECTOTCORR"] else None,
            "ps": float(params.get("PS", {}).get(ts)) if "PS" in params and ts in params["PS"] else None,
        }
        rows.append(row)

    return rows


def get_nasa_schema():
    if not HAS_PYSPARK:
        return None
    return StructType([
        StructField("latitude", DoubleType(), False),
        StructField("longitude", DoubleType(), False),
        StructField("raw_timestamp", StringType(), False),
        StructField("t2m", DoubleType(), True),
        StructField("allsky_sfc_sw_dwn", DoubleType(), True),
        StructField("clrsky_sfc_sw_dwn", DoubleType(), True),
        StructField("ws2m", DoubleType(), True),
        StructField("ws10m", DoubleType(), True),
        StructField("wd2m", DoubleType(), True),
        StructField("rh2m", DoubleType(), True),
        StructField("prectotcorr", DoubleType(), True),
        StructField("ps", DoubleType(), True),
    ])


def main():
    if not HAS_PYSPARK:
        raise RuntimeError("PySpark runtime required for Glue job execution.")

    args = getResolvedOptions(
        sys.argv,
        ['JOB_NAME', 'environment', 'run_date', 'source', 'data_lake_bucket']
    )

    sc = SparkContext()
    glueContext = GlueContext(sc)
    spark = glueContext.spark_session
    job = Job(glueContext)
    job.init(args['JOB_NAME'], args)

    bucket = args['data_lake_bucket']
    environment = args['environment']
    raw_path = f"s3://{bucket}/raw/nasa_power/"
    bronze_path = f"s3://{bucket}/bronze/nasa_power/"
    audit_table = f"solar-fleet-audit-log-{environment}"
    delta_audit_path = f"s3://{bucket}/audit/pipeline_runs/"

    run_id = str(uuid.uuid4())
    logger.info(f"Starting Bronze NASA POWER ingestion for {args['run_date']}, run_id: {run_id}")

    with AuditLogger(
        spark=spark,
        run_id=run_id,
        source_system="nasa_power",
        dataset="meteorology",
        job_name=args['JOB_NAME'],
        environment=environment,
        dynamodb_table_name=audit_table,
        delta_audit_path=delta_audit_path,
    ) as audit:
        nasa_schema = get_nasa_schema()
        all_rows = []
        try:
            import boto3
            s3_client = boto3.client("s3")
            paginator = s3_client.get_paginator("list_objects_v2")
            all_keys = [
                obj["Key"] for page in paginator.paginate(Bucket=bucket, Prefix="raw/nasa_power/")
                for obj in page.get("Contents", []) if obj["Key"].endswith(".json")
            ]
            # Identify files that have a verified _utc.json counterpart
            utc_bases = {k.replace("_utc.json", ".json") for k in all_keys if k.endswith("_utc.json")}
            selected_keys = []
            for k in sorted(all_keys):
                if k in utc_bases:
                    logger.info(f"Skipping legacy LST file {k} because verified UTC file exists.")
                    continue
                selected_keys.append(k)

            for key in selected_keys:
                try:
                    raw_obj = s3_client.get_object(Bucket=bucket, Key=key)
                    text = raw_obj["Body"].read().decode("utf-8")
                    parsed = parse_nasa_geojson(text)
                    all_rows.extend(parsed)
                    logger.info(f"Parsed {len(parsed)} rows from s3://{bucket}/{key}")
                except Exception as e:
                    logger.warning(f"Error reading {key}: {e}")

            if all_rows:
                df = spark.createDataFrame(all_rows, schema=nasa_schema)
            else:
                logger.info("No rows parsed, creating empty DataFrame with schema")
                df = spark.createDataFrame([], schema=nasa_schema)
            input_count = df.count()
        except Exception as err:
            logger.warning(f"No raw NASA files found or read failed at {raw_path}: {err}")
            df = spark.createDataFrame([], schema=nasa_schema)
            input_count = 0
        logger.info(f"Flattened {input_count} NASA POWER hourly records from {raw_path}")
        audit.update_metrics(records_read=input_count)

        if input_count == 0:
            logger.warning("No NASA POWER records to process.")
            job.commit()
            return

        df_meta = df \
            .withColumn("_ingest_timestamp", F.current_timestamp()) \
            .withColumn("_ingestion_run_id", F.lit(run_id)) \
            .withColumn("_source_system", F.lit("nasa_power")) \
            .withColumn(
                "_record_hash",
                F.sha2(
                    F.concat_ws(
                        "||",
                        F.col("latitude").cast("string"),
                        F.col("longitude").cast("string"),
                        F.col("raw_timestamp"),
                        F.coalesce(F.col("t2m").cast("string"), F.lit("")),
                        F.coalesce(F.col("allsky_sfc_sw_dwn").cast("string"), F.lit(""))
                    ),
                    256
                )
            )

        df_final = df_meta.withColumn(
            "year",
            F.coalesce(F.substring(F.col("raw_timestamp"), 1, 4).cast("integer"), F.year(F.current_timestamp()))
        )

        logger.info(f"Writing Bronze NASA POWER to Delta: {bronze_path}")
        if DeltaTable.isDeltaTable(spark, bronze_path):
            delta_target = DeltaTable.forPath(spark, bronze_path)
            delta_target.alias("target") \
                .merge(
                    df_final.alias("source"),
                    "target._record_hash = source._record_hash"
                ) \
                .whenNotMatchedInsertAll() \
                .execute()
        else:
            df_final.write \
                .format("delta") \
                .partitionBy("year") \
                .mode("append") \
                .option("mergeSchema", "true") \
                .save(bronze_path)

        output_count = df_final.count()
        audit.update_metrics(records_written=output_count)
        logger.info(f"Bronze NASA POWER ingestion complete. Written: {output_count}")

    job.commit()


if __name__ == "__main__":
    main()
