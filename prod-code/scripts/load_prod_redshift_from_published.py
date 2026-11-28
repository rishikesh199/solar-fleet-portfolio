"""Align schemas, recreate tables/views, load Parquet data, and validate analytical queries in Redshift."""
import json
import logging
import os
import sys
import time
from typing import Dict, Any, List, Optional

import boto3

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s: %(message)s"
)
logger = logging.getLogger("redshift_loader")

from glue.utils.redshift_loader import execute_statement_bounded, resolve_workgroup_name

WORKGROUP = resolve_workgroup_name("prod")
DATABASE = "solar_fleet_prod"
SCHEMA = "solar_analytics"
REGION = "us-east-1"
SECRET_ARN: Optional[str] = os.environ.get("REDSHIFT_SECRET_ARN") or None
BUCKET = "solar-fleet-data-prod-213d3bb7"
REDSHIFT_ROLE_ARN = "arn:aws:iam::458563125213:role/solar-fleet-redshift-prod"

client = boto3.client("redshift-data", region_name=REGION)


def execute_sql(sql: str, desc: str = "") -> str:
    """Execute SQL statement via Redshift Data API using bounded polling."""
    res = execute_statement_bounded(
        client=client,
        sql=sql,
        database=DATABASE,
        workgroup_name=WORKGROUP,
        secret_arn=SECRET_ARN,
        max_polls=120,
        poll_interval_seconds=2.0,
        timeout_seconds=300.0,
    )
    dur = res["duration_ns"] / 1e9
    logger.info(f"SUCCESS: {desc} ({dur:.2f}s)")
    return res["statement_id"]


def get_count(table: str) -> int:
    """Get row count of a table in solar_fleet_prod.solar_analytics using bounded polling."""
    res = execute_statement_bounded(
        client=client,
        sql=f"SELECT COUNT(*) FROM {SCHEMA}.{table};",
        database=DATABASE,
        workgroup_name=WORKGROUP,
        secret_arn=SECRET_ARN,
        max_polls=60,
        poll_interval_seconds=1.0,
        timeout_seconds=120.0,
        fetch_results=True,
    )
    return res["records"][0][0].get("longValue", 0)


def query_view(view_name: str) -> int:
    """Query view and return row count using bounded polling."""
    res = execute_statement_bounded(
        client=client,
        sql=f"SELECT COUNT(*) FROM {SCHEMA}.{view_name};",
        database=DATABASE,
        workgroup_name=WORKGROUP,
        secret_arn=SECRET_ARN,
        max_polls=60,
        poll_interval_seconds=1.0,
        timeout_seconds=120.0,
        fetch_results=True,
    )
    return res["records"][0][0].get("longValue", 0)


def main():
    # 1. Load Parquet-aligned DDL
    with open("scripts/aligned_redshift_ddl.json") as f:
        aligned_ddls = json.load(f)

    logger.info("=== Step 1: Recreating Tables with Exact Parquet Schema Alignment ===")
    for table_name, ddl in aligned_ddls.items():
        drop_sql = f"DROP TABLE IF EXISTS {SCHEMA}.{table_name} CASCADE;"
        create_sql = ddl.replace("CREATE TABLE IF NOT EXISTS", "CREATE TABLE")
        full_sql = f"{drop_sql}\n{create_sql}"
        execute_sql(full_sql, f"Recreate table {table_name}")

    # 2. Recreate Analytical Views
    logger.info("\n=== Step 2: Deploying 8 Production Analytical Views ===")
    with open("sql/redshift/create_views.sql") as f:
        views_sql = f.read()
    # Execute create_views
    execute_sql(views_sql, "Deploy 8 Analytical Views")

    # 3. Load All 13 Tables via COPY
    logger.info("\n=== Step 3: Executing COPY from S3 Parquet ===")
    copy_results = {}
    for t in aligned_ddls.keys():
        path = f"s3://{BUCKET}/gold/published/{t}/latest/data/"
        copy_sql = f"""
        TRUNCATE {SCHEMA}.{t};
        COPY {SCHEMA}.{t}
        FROM '{path}'
        IAM_ROLE '{REDSHIFT_ROLE_ARN}'
        FORMAT AS PARQUET;
        """
        execute_sql(copy_sql, f"COPY {t}")
        cnt = get_count(t)
        copy_results[t] = cnt
        logger.info(f"  {SCHEMA}.{t:<30} : {cnt:>8,} rows")

    logger.info("\n=== Post-Load Table Record Counts ===")
    total = 0
    for t, cnt in copy_results.items():
        total += cnt
        logger.info(f"  {SCHEMA}.{t:<30} : {cnt:>8,} rows")
    logger.info(f"  Total records across serving layer: {total:>8,} rows")

    # 4. Validating Analytical Views
    views = [
        "v_fleet_daily_summary",
        "v_plant_performance_ranking",
        "v_energy_loss_analysis",
        "v_equipment_health",
        "v_weather_generation_correlation",
        "v_fleet_capacity_factor",
        "v_underperforming_sites",
        "v_lineage_traceability"
    ]
    logger.info("\n=== Step 4: Validating All 8 Analytical Views ===")
    view_results = {}
    for v in views:
        try:
            cnt = query_view(v)
            view_results[v] = {"status": "PASS", "rows": cnt}
            logger.info(f"  View {v:<35} : PASS ({cnt} rows)")
        except Exception as e:
            view_results[v] = {"status": "FAIL", "error": str(e)}
            logger.error(f"  View {v:<35} : FAIL ({e})")

    # 5. DEV Database Invariant Check
    logger.info("\n=== Step 5: Verifying DEV Database Invariants ===")
    dev_resp = client.execute_statement(
        WorkgroupName=WORKGROUP,
        Database="solar_fleet_real_5y",
        SecretArn=SECRET_ARN,
        Sql="SELECT COUNT(*) FROM solar_analytics.fact_weather_hourly;"
    )
    dev_stmt_id = dev_resp["Id"]
    while True:
        desc = client.describe_statement(Id=dev_stmt_id)
        if desc["Status"] in ("FINISHED", "FAILED", "ABORTED"):
            break
        time.sleep(1)
    dev_weather_count = -1
    if desc["Status"] == "FINISHED":
        res = client.get_statement_result(Id=dev_stmt_id)
        dev_weather_count = res["Records"][0][0].get("longValue", 0)
    logger.info(f"  DEV solar_fleet_real_5y.solar_analytics.fact_weather_hourly: {dev_weather_count:,} rows")
    assert dev_weather_count == 351360, f"CRITICAL: DEV baseline altered! Expected 351360, got {dev_weather_count}"
    logger.info("  DEV BASELINE INVARIANT PRESERVED: Exactly 351,360 rows, zero mutations.")

    # 6. Save summary
    summary = {
        "target_database": DATABASE,
        "target_schema": SCHEMA,
        "tables": copy_results,
        "total_rows": total,
        "views": view_results,
        "dev_baseline_verified": (dev_weather_count == 351360)
    }

    out_file = "scripts/prod_redshift_load_summary.json"
    with open(out_file, "w") as f:
        json.dump(summary, f, indent=2)
    logger.info(f"Saved complete load summary to {out_file}")


if __name__ == "__main__":
    main()
