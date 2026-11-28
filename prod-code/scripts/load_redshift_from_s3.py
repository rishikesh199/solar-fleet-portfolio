"""Execute S3 Gold Parquet to Redshift COPY & Merge loading."""
import re
import sys
import time
import boto3

WORKGROUP_NAME = "default-workgroup"
DATABASE_NAME = "dev"
REGION = "us-east-1"
SECRET_ARN = "arn:aws:secretsmanager:us-east-1:458563125213:secret:solar-fleet/redshift-credentials-dev-7DlsKj"
S3_BUCKET = "solar-fleet-data-dev-dce2bda6"
REDSHIFT_ROLE_ARN = "arn:aws:iam::458563125213:role/solar-fleet-redshift-dev"


def execute_sql(client, sql: str, desc: str = ""):
    """Execute a single SQL statement and wait for completion."""
    print(f"Executing: {desc or sql[:80]}...")
    resp = client.execute_statement(
        WorkgroupName=WORKGROUP_NAME,
        Database=DATABASE_NAME,
        SecretArn=SECRET_ARN,
        Sql=sql
    )
    stmt_id = resp["Id"]
    
    while True:
        status_resp = client.describe_statement(Id=stmt_id)
        status = status_resp["Status"]
        if status in ("FINISHED", "FAILED", "ABORTED"):
            break
        time.sleep(1)
        
    if status != "FINISHED":
        error = status_resp.get("Error", "Unknown error")
        print(f"FAILED: {desc}\nError: {error}\nSQL:\n{sql}")
        raise RuntimeError(f"Statement failed with status {status}: {error}")
        
    duration = status_resp.get('Duration', 0) / 1e9
    print(f"SUCCESS: {desc or sql[:60]} (Duration: {duration:.2f}s)")


def get_query_results(client, sql: str):
    """Execute query and return records."""
    resp = client.execute_statement(
        WorkgroupName=WORKGROUP_NAME,
        Database=DATABASE_NAME,
        SecretArn=SECRET_ARN,
        Sql=sql
    )
    stmt_id = resp["Id"]
    while True:
        status_resp = client.describe_statement(Id=stmt_id)
        status = status_resp["Status"]
        if status in ("FINISHED", "FAILED", "ABORTED"):
            break
        time.sleep(1)
        
    if status != "FINISHED":
        raise RuntimeError(f"Query failed: {status_resp.get('Error')}")
        
    if not status_resp.get("HasResultSet"):
        return []
        
    result_resp = client.get_statement_result(Id=stmt_id)
    return result_resp.get("Records", [])


def main():
    client = boto3.client("redshift-data", region_name=REGION)
    
    print("=== Loading Redshift Tables from S3 Gold Published Snapshots ===")
    
    # 8 tables to load using latest manifest.json
    tables = [
        "dim_date",
        "dim_site",
        "dim_equipment",
        "fact_plant_daily",
        "fact_energy_loss",
        "fact_equipment_performance",
        "fact_weather_hourly",
        "fact_generation_interval"
    ]
    
    # 1. Load dim_date
    print("\n--- 1. Loading dim_date ---")
    manifest_url = f"s3://{S3_BUCKET}/gold/published/dim_date/manifest.json"
    sql_date = f"""
    TRUNCATE solar_analytics.dim_date;
    COPY solar_analytics.dim_date
    FROM '{manifest_url}'
    IAM_ROLE '{REDSHIFT_ROLE_ARN}'
    FORMAT AS PARQUET
    MANIFEST;
    """
    execute_sql(client, sql_date, "Load dim_date via COPY")
    
    # 2. Load dim_site (SCD2 merge)
    print("\n--- 2. Loading dim_site ---")
    manifest_url = f"s3://{S3_BUCKET}/gold/published/dim_site/manifest.json"
    sql_site = f"""
    CREATE TEMP TABLE staging_dim_site (LIKE solar_analytics.dim_site);
    COPY staging_dim_site
    FROM '{manifest_url}'
    IAM_ROLE '{REDSHIFT_ROLE_ARN}'
    FORMAT AS PARQUET
    MANIFEST;
    BEGIN TRANSACTION;
    DELETE FROM solar_analytics.dim_site
    USING staging_dim_site
    WHERE solar_analytics.dim_site.site_key = staging_dim_site.site_key
      AND solar_analytics.dim_site.effective_from = staging_dim_site.effective_from;
    INSERT INTO solar_analytics.dim_site SELECT * FROM staging_dim_site;
    END TRANSACTION;
    DROP TABLE staging_dim_site;
    """
    execute_sql(client, sql_site, "Load dim_site with SCD2 merge")
    
    # 3. Load dim_equipment
    print("\n--- 3. Loading dim_equipment ---")
    manifest_url = f"s3://{S3_BUCKET}/gold/published/dim_equipment/manifest.json"
    sql_eq = f"""
    CREATE TEMP TABLE staging_dim_equipment (LIKE solar_analytics.dim_equipment);
    COPY staging_dim_equipment
    FROM '{manifest_url}'
    IAM_ROLE '{REDSHIFT_ROLE_ARN}'
    FORMAT AS PARQUET
    MANIFEST;
    BEGIN TRANSACTION;
    DELETE FROM solar_analytics.dim_equipment
    USING staging_dim_equipment
    WHERE solar_analytics.dim_equipment.equipment_key = staging_dim_equipment.equipment_key;
    INSERT INTO solar_analytics.dim_equipment SELECT * FROM staging_dim_equipment;
    END TRANSACTION;
    DROP TABLE staging_dim_equipment;
    """
    execute_sql(client, sql_eq, "Load dim_equipment with merge")
    
    # 4. Load fact_plant_daily
    print("\n--- 4. Loading fact_plant_daily ---")
    manifest_url = f"s3://{S3_BUCKET}/gold/published/fact_plant_daily/manifest.json"
    sql_plant = f"""
    CREATE TEMP TABLE staging_fact_plant_daily (LIKE solar_analytics.fact_plant_daily);
    COPY staging_fact_plant_daily
    FROM '{manifest_url}'
    IAM_ROLE '{REDSHIFT_ROLE_ARN}'
    FORMAT AS PARQUET
    MANIFEST;
    BEGIN TRANSACTION;
    DELETE FROM solar_analytics.fact_plant_daily
    USING staging_fact_plant_daily
    WHERE solar_analytics.fact_plant_daily.site_key = staging_fact_plant_daily.site_key
      AND solar_analytics.fact_plant_daily.date_key = staging_fact_plant_daily.date_key;
    INSERT INTO solar_analytics.fact_plant_daily SELECT * FROM staging_fact_plant_daily;
    END TRANSACTION;
    DROP TABLE staging_fact_plant_daily;
    """
    execute_sql(client, sql_plant, "Load fact_plant_daily with grain merge")
    
    # 5. Load fact_energy_loss
    print("\n--- 5. Loading fact_energy_loss ---")
    manifest_url = f"s3://{S3_BUCKET}/gold/published/fact_energy_loss/manifest.json"
    sql_loss = f"""
    CREATE TEMP TABLE staging_fact_energy_loss (LIKE solar_analytics.fact_energy_loss);
    COPY staging_fact_energy_loss
    FROM '{manifest_url}'
    IAM_ROLE '{REDSHIFT_ROLE_ARN}'
    FORMAT AS PARQUET
    MANIFEST;
    BEGIN TRANSACTION;
    DELETE FROM solar_analytics.fact_energy_loss
    USING staging_fact_energy_loss
    WHERE solar_analytics.fact_energy_loss.site_key = staging_fact_energy_loss.site_key
      AND solar_analytics.fact_energy_loss.date_key = staging_fact_energy_loss.date_key;
    INSERT INTO solar_analytics.fact_energy_loss SELECT * FROM staging_fact_energy_loss;
    END TRANSACTION;
    DROP TABLE staging_fact_energy_loss;
    """
    execute_sql(client, sql_loss, "Load fact_energy_loss with grain merge")
    
    # 6. Load fact_equipment_performance
    print("\n--- 6. Loading fact_equipment_performance ---")
    manifest_url = f"s3://{S3_BUCKET}/gold/published/fact_equipment_performance/manifest.json"
    sql_ep = f"""
    CREATE TEMP TABLE staging_fact_equipment_performance (LIKE solar_analytics.fact_equipment_performance);
    COPY staging_fact_equipment_performance
    FROM '{manifest_url}'
    IAM_ROLE '{REDSHIFT_ROLE_ARN}'
    FORMAT AS PARQUET
    MANIFEST;
    BEGIN TRANSACTION;
    DELETE FROM solar_analytics.fact_equipment_performance
    USING staging_fact_equipment_performance
    WHERE solar_analytics.fact_equipment_performance.equipment_key = staging_fact_equipment_performance.equipment_key
      AND solar_analytics.fact_equipment_performance.date_key = staging_fact_equipment_performance.date_key;
    INSERT INTO solar_analytics.fact_equipment_performance SELECT * FROM staging_fact_equipment_performance;
    END TRANSACTION;
    DROP TABLE staging_fact_equipment_performance;
    """
    execute_sql(client, sql_ep, "Load fact_equipment_performance with grain merge")
    
    # 7. Load fact_weather_hourly
    print("\n--- 7. Loading fact_weather_hourly ---")
    manifest_url = f"s3://{S3_BUCKET}/gold/published/fact_weather_hourly/manifest.json"
    sql_weather = f"""
    CREATE TEMP TABLE staging_fact_weather_hourly (LIKE solar_analytics.fact_weather_hourly);
    COPY staging_fact_weather_hourly
    FROM '{manifest_url}'
    IAM_ROLE '{REDSHIFT_ROLE_ARN}'
    FORMAT AS PARQUET
    MANIFEST;
    BEGIN TRANSACTION;
    DELETE FROM solar_analytics.fact_weather_hourly
    USING staging_fact_weather_hourly
    WHERE solar_analytics.fact_weather_hourly.weather_location_key = staging_fact_weather_hourly.weather_location_key
      AND solar_analytics.fact_weather_hourly.event_timestamp_utc = staging_fact_weather_hourly.event_timestamp_utc;
    INSERT INTO solar_analytics.fact_weather_hourly SELECT * FROM staging_fact_weather_hourly;
    END TRANSACTION;
    DROP TABLE staging_fact_weather_hourly;
    """
    execute_sql(client, sql_weather, "Load fact_weather_hourly with grain merge")
    
    # 8. Load fact_generation_interval
    print("\n--- 8. Loading fact_generation_interval ---")
    manifest_url = f"s3://{S3_BUCKET}/gold/published/fact_generation_interval/manifest.json"
    sql_gen = f"""
    CREATE TEMP TABLE staging_fact_generation_interval (LIKE solar_analytics.fact_generation_interval);
    COPY staging_fact_generation_interval
    FROM '{manifest_url}'
    IAM_ROLE '{REDSHIFT_ROLE_ARN}'
    FORMAT AS PARQUET
    MANIFEST;
    BEGIN TRANSACTION;
    DELETE FROM solar_analytics.fact_generation_interval
    USING staging_fact_generation_interval
    WHERE solar_analytics.fact_generation_interval.site_key = staging_fact_generation_interval.site_key
      AND solar_analytics.fact_generation_interval.event_timestamp_utc = staging_fact_generation_interval.event_timestamp_utc
      AND (solar_analytics.fact_generation_interval.equipment_key = staging_fact_generation_interval.equipment_key 
           OR (solar_analytics.fact_generation_interval.equipment_key IS NULL AND staging_fact_generation_interval.equipment_key IS NULL));
    INSERT INTO solar_analytics.fact_generation_interval SELECT * FROM staging_fact_generation_interval;
    END TRANSACTION;
    DROP TABLE staging_fact_generation_interval;
    """
    execute_sql(client, sql_gen, "Load fact_generation_interval with grain merge")
    
    # Row counts verification
    print("\n=== Row Count Verification in Redshift ===")
    for t in tables:
        rows = get_query_results(client, f"SELECT COUNT(*) FROM solar_analytics.{t};")
        cnt = rows[0][0].get("longValue", 0) if rows else 0
        print(f"  solar_analytics.{t:28} : {cnt} rows")
        
    print("\n=== Analytical View Sample Query ===")
    sample = get_query_results(client, "SELECT calendar_date, active_sites_count, fleet_total_generation_kwh, fleet_avg_performance_ratio FROM solar_analytics.v_fleet_daily_summary ORDER BY calendar_date DESC LIMIT 5;")
    for row in sample:
        vals = [list(col.values())[0] for col in row]
        print(f"  {vals}")
        
    print("\n=== S3 to Redshift Load Completed Successfully! ===")


if __name__ == "__main__":
    main()
