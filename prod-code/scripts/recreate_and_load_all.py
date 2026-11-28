"""Recreate tables with exact Parquet matching types, recreate views, and execute full COPY."""
import time
import boto3

WORKGROUP_NAME = "default-workgroup"
DATABASE_NAME = "dev"
REGION = "us-east-1"
SECRET_ARN = "arn:aws:secretsmanager:us-east-1:458563125213:secret:solar-fleet/redshift-credentials-dev-7DlsKj"
S3_BUCKET = "solar-fleet-data-dev-dce2bda6"


def get_latest_run_id() -> str:
    s3 = boto3.client("s3", region_name=REGION)
    resp = s3.list_objects_v2(Bucket=S3_BUCKET, Prefix="gold/published/fact_plant_daily/run_")
    runs_by_time = {}
    for obj in resp.get("Contents", []):
        parts = obj["Key"].split("/")
        for p in parts:
            if p.startswith("run_"):
                r = p[4:]
                if r not in runs_by_time or obj["LastModified"] > runs_by_time[r]:
                    runs_by_time[r] = obj["LastModified"]
    if runs_by_time:
        latest = sorted(runs_by_time.items(), key=lambda x: x[1])[-1][0]
        print(f"Detected latest published run_id by timestamp: {latest} ({runs_by_time[latest]})")
        return latest
    return "968aeb48-446f-457a-a402-279c8c38af57"


RUN_ID = get_latest_run_id()

client = boto3.client("redshift-data", region_name=REGION)


def exec_sql(sql: str, desc: str = ""):
    print(f"Executing: {desc or sql[:70]}...")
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
        err = status_resp.get("Error")
        print(f"FAILED: {desc}\nError: {err}\nSQL:\n{sql}")
        raise RuntimeError(f"Failed: {err}")
    dur = status_resp.get("Duration", 0) / 1e9
    print(f"SUCCESS: {desc or sql[:60]} ({dur:.2f}s)")


def get_count(table: str) -> int:
    resp = client.execute_statement(
        WorkgroupName=WORKGROUP_NAME,
        Database=DATABASE_NAME,
        SecretArn=SECRET_ARN,
        Sql=f"SELECT COUNT(*) FROM solar_analytics.{table};"
    )
    stmt_id = resp["Id"]
    while True:
        desc = client.describe_statement(Id=stmt_id)
        if desc["Status"] in ("FINISHED", "FAILED", "ABORTED"):
            break
        time.sleep(1)
    if desc["Status"] == "FINISHED":
        res = client.get_statement_result(Id=stmt_id)
        return res["Records"][0][0]["longValue"]
    return -1


def main():
    print("=== Aligning DDL with Parquet Types and Recreating Tables ===")
    
    # 1. dim_date
    exec_sql("""
    DROP TABLE IF EXISTS solar_analytics.dim_date CASCADE;
    CREATE TABLE solar_analytics.dim_date (
        calendar_date VARCHAR(20) NOT NULL,
        date_key BIGINT NOT NULL,
        day_name VARCHAR(20),
        day_of_month BIGINT,
        day_of_week BIGINT,
        is_leap_year BOOLEAN,
        is_weekend BOOLEAN,
        month BIGINT,
        month_name VARCHAR(20),
        quarter BIGINT,
        year BIGINT,
        PRIMARY KEY (date_key)
    )
    DISTSTYLE ALL
    SORTKEY (date_key);
    """, "Recreate dim_date")
    
    # 2. dim_site
    exec_sql("""
    DROP TABLE IF EXISTS solar_analytics.dim_site CASCADE;
    CREATE TABLE solar_analytics.dim_site (
        azimuth_deg FLOAT,
        city VARCHAR(100),
        install_date VARCHAR(20),
        latitude FLOAT,
        longitude FLOAT,
        module_type VARCHAR(50),
        nameplate_capacity_kw FLOAT,
        site_id VARCHAR(50),
        site_name VARCHAR(100),
        state VARCHAR(10),
        tilt_deg FLOAT,
        tracking_type VARCHAR(50),
        site_key INT,
        capacity_kw FLOAT,
        record_hash VARCHAR(64),
        effective_from TIMESTAMP,
        effective_to TIMESTAMP,
        is_current BOOLEAN,
        PRIMARY KEY (site_key)
    )
    DISTSTYLE ALL
    SORTKEY (site_key, is_current);
    """, "Recreate dim_site")
    
    # 3. dim_equipment
    exec_sql("""
    DROP TABLE IF EXISTS solar_analytics.dim_equipment CASCADE;
    CREATE TABLE solar_analytics.dim_equipment (
        equipment_id VARCHAR(50),
        equipment_key BIGINT,
        equipment_type VARCHAR(50),
        rated_efficiency FLOAT,
        site_key BIGINT,
        PRIMARY KEY (equipment_key)
    )
    DISTSTYLE ALL
    SORTKEY (equipment_key);
    """, "Recreate dim_equipment")
    
    # 4. dim_source (order: description, source_key, source_name)
    exec_sql("""
    DROP TABLE IF EXISTS solar_analytics.dim_source CASCADE;
    CREATE TABLE solar_analytics.dim_source (
        description VARCHAR(255),
        source_key BIGINT NOT NULL,
        source_name VARCHAR(50) NOT NULL,
        PRIMARY KEY (source_key)
    )
    DISTSTYLE ALL
    SORTKEY (source_key);
    """, "Recreate dim_source")

    # 5. dim_geography (order: city, country, geography_key, latitude, longitude, state)
    exec_sql("""
    DROP TABLE IF EXISTS solar_analytics.dim_geography CASCADE;
    CREATE TABLE solar_analytics.dim_geography (
        city VARCHAR(100),
        country VARCHAR(50),
        geography_key BIGINT NOT NULL,
        latitude FLOAT,
        longitude FLOAT,
        state VARCHAR(10),
        PRIMARY KEY (geography_key)
    )
    DISTSTYLE ALL
    SORTKEY (geography_key);
    """, "Recreate dim_geography")

    # 6. dim_system (order: site_key, system_id, system_key, system_name, system_type)
    exec_sql("""
    DROP TABLE IF EXISTS solar_analytics.dim_system CASCADE;
    CREATE TABLE solar_analytics.dim_system (
        site_key BIGINT NOT NULL,
        system_id VARCHAR(50) NOT NULL,
        system_key BIGINT NOT NULL,
        system_name VARCHAR(100),
        system_type VARCHAR(50),
        PRIMARY KEY (system_key)
    )
    DISTSTYLE ALL
    SORTKEY (system_key);
    """, "Recreate dim_system")

    # 7. dim_weather_location (order: elevation, latitude, location_id, longitude, source, timezone_name, weather_location_key)
    exec_sql("""
    DROP TABLE IF EXISTS solar_analytics.dim_weather_location CASCADE;
    CREATE TABLE solar_analytics.dim_weather_location (
        elevation FLOAT,
        latitude FLOAT,
        location_id VARCHAR(50) NOT NULL,
        longitude FLOAT,
        source VARCHAR(50),
        timezone_name VARCHAR(50),
        weather_location_key BIGINT NOT NULL,
        PRIMARY KEY (weather_location_key)
    )
    DISTSTYLE ALL
    SORTKEY (weather_location_key);
    """, "Recreate dim_weather_location")

    # 8. fact_equipment_performance (nullable equipment_key)
    exec_sql("""
    DROP TABLE IF EXISTS solar_analytics.fact_equipment_performance CASCADE;
    CREATE TABLE solar_analytics.fact_equipment_performance (
        equipment_key INT,
        date_key INT,
        daily_generation_kwh FLOAT,
        avg_efficiency_pct FLOAT,
        operating_hours FLOAT,
        max_power_kw FLOAT,
        anomaly_flag BOOLEAN,
        anomaly_type VARCHAR(50)
    )
    DISTSTYLE KEY
    DISTKEY (equipment_key)
    SORTKEY (date_key);
    """, "Recreate fact_equipment_performance")
    
    # Recreate the 5 analytical views
    print("\n--- Recreating Analytical Views ---")
    views = [
        ("v_fleet_daily_summary", """
        CREATE OR REPLACE VIEW solar_analytics.v_fleet_daily_summary AS
        SELECT
            d.calendar_date,
            d.year,
            d.month,
            d.month_name,
            COUNT(DISTINCT p.site_key) AS active_sites_count,
            ROUND(SUM(s.capacity_kw), 2) AS total_fleet_capacity_kw,
            ROUND(SUM(p.daily_generation_kwh), 2) AS fleet_total_generation_kwh,
            ROUND(SUM(p.expected_generation_kwh), 2) AS fleet_expected_generation_kwh,
            ROUND(AVG(p.performance_ratio), 4) AS fleet_avg_performance_ratio,
            ROUND(AVG(p.capacity_factor), 4) AS fleet_avg_capacity_factor,
            ROUND(AVG(p.availability_pct), 2) AS fleet_avg_availability_pct,
            ROUND(SUM(el.energy_loss_kwh), 2) AS fleet_total_energy_loss_kwh
        FROM solar_analytics.fact_plant_daily p
        JOIN solar_analytics.dim_date d ON p.date_key = d.date_key
        JOIN solar_analytics.dim_site s ON p.site_key = s.site_key AND s.is_current = TRUE
        LEFT JOIN solar_analytics.fact_energy_loss el ON p.site_key = el.site_key AND p.date_key = el.date_key
        GROUP BY d.calendar_date, d.year, d.month, d.month_name;
        """),
        ("v_plant_performance_ranking", """
        CREATE OR REPLACE VIEW solar_analytics.v_plant_performance_ranking AS
        SELECT
            d.calendar_date,
            s.site_id,
            s.site_name,
            s.city,
            s.state,
            s.nameplate_capacity_kw,
            p.daily_generation_kwh,
            p.expected_generation_kwh,
            p.peak_power_kw,
            p.performance_ratio,
            p.capacity_factor,
            p.specific_yield_kwh_kwp,
            p.peak_sun_hours,
            p.availability_pct,
            p.plant_rank
        FROM solar_analytics.fact_plant_daily p
        JOIN solar_analytics.dim_date d ON p.date_key = d.date_key
        JOIN solar_analytics.dim_site s ON p.site_key = s.site_key AND s.is_current = TRUE;
        """),
        ("v_energy_loss_analysis", """
        CREATE OR REPLACE VIEW solar_analytics.v_energy_loss_analysis AS
        SELECT
            d.calendar_date,
            s.site_id,
            s.site_name,
            s.state,
            s.nameplate_capacity_kw,
            el.expected_generation_kwh,
            el.actual_generation_kwh,
            el.energy_loss_kwh,
            el.loss_percentage,
            el.loss_classification,
            el.calculation_version
        FROM solar_analytics.fact_energy_loss el
        JOIN solar_analytics.dim_date d ON el.date_key = d.date_key
        JOIN solar_analytics.dim_site s ON el.site_key = s.site_key AND s.is_current = TRUE;
        """),
        ("v_equipment_health", """
        CREATE OR REPLACE VIEW solar_analytics.v_equipment_health AS
        SELECT
            d.calendar_date,
            s.site_name,
            e.equipment_id,
            e.equipment_type,
            e.rated_efficiency,
            ep.daily_generation_kwh,
            ep.avg_efficiency_pct,
            ep.operating_hours,
            ep.max_power_kw,
            ep.anomaly_flag,
            ep.anomaly_type
        FROM solar_analytics.fact_equipment_performance ep
        JOIN solar_analytics.dim_date d ON ep.date_key = d.date_key
        JOIN solar_analytics.dim_equipment e ON ep.equipment_key = e.equipment_key
        JOIN solar_analytics.dim_site s ON e.site_key = s.site_key AND s.is_current = TRUE;
        """),
        ("v_weather_generation_correlation", """
        CREATE OR REPLACE VIEW solar_analytics.v_weather_generation_correlation AS
        WITH daily_weather AS (
            SELECT
                date_key,
                ROUND(AVG(ghi_w_m2), 2) AS avg_ghi_w_m2,
                ROUND(AVG(air_temp_c), 2) AS avg_air_temp_c,
                ROUND(AVG(wind_speed_m_s), 2) AS avg_wind_speed_m_s,
                ROUND(AVG(relative_humidity_pct), 2) AS avg_humidity_pct
            FROM solar_analytics.fact_weather_hourly
            GROUP BY date_key
        )
        SELECT
            d.calendar_date,
            s.site_id,
            s.site_name,
            p.daily_generation_kwh,
            p.performance_ratio,
            p.avg_irradiance_w_m2,
            p.peak_sun_hours,
            w.avg_ghi_w_m2,
            w.avg_air_temp_c,
            w.avg_wind_speed_m_s,
            w.avg_humidity_pct
        FROM solar_analytics.fact_plant_daily p
        JOIN solar_analytics.dim_date d ON p.date_key = d.date_key
        JOIN solar_analytics.dim_site s ON p.site_key = s.site_key AND s.is_current = TRUE
        LEFT JOIN daily_weather w ON p.date_key = w.date_key;
        """)
    ]
    for v_name, v_sql in views:
        exec_sql(v_sql, f"Create view {v_name}")

    # Now load all 8 tables via COPY
    print("\n--- Loading All 8 Tables via COPY from S3 ---")
    tables_to_load = [
        "dim_date",
        "dim_site",
        "dim_equipment",
        "dim_source",
        "dim_geography",
        "dim_system",
        "dim_weather_location",
        "fact_plant_daily",
        "fact_energy_loss",
        "fact_equipment_performance",
        "fact_weather_hourly",
        "fact_generation_interval"
    ]
    for t in tables_to_load:
        path = f"s3://{S3_BUCKET}/gold/published/{t}/run_{RUN_ID}/data/"
        copy_sql = f"TRUNCATE solar_analytics.{t}; COPY solar_analytics.{t} FROM '{path}' IAM_ROLE default FORMAT AS PARQUET;"
        exec_sql(copy_sql, f"COPY {t}")

    print("\n=== Final Table Row Counts in Redshift ===")
    total = 0
    for t in tables_to_load:
        cnt = get_count(t)
        total += cnt
        print(f"  solar_analytics.{t:30} : {cnt:,} rows")
    print(f"  Total records across serving layer      : {total:,} rows")

    def print_view(name: str, sql: str):
        print(f"\n=== View: {name} ===")
        res_resp = client.execute_statement(
            WorkgroupName=WORKGROUP_NAME,
            Database=DATABASE_NAME,
            SecretArn=SECRET_ARN,
            Sql=sql
        )
        while True:
            desc = client.describe_statement(Id=res_resp["Id"])
            if desc["Status"] in ("FINISHED", "FAILED", "ABORTED"):
                break
            time.sleep(1)
        if desc["Status"] == "FINISHED":
            res = client.get_statement_result(Id=res_resp["Id"])
            cols = [c["name"] for c in desc.get("ResultMetadata", {}).get("ColumnMetadata", [])] if "ResultMetadata" in desc else []
            if cols:
                print("  Columns:", " | ".join(cols))
            for r in res["Records"][:5]:
                row_vals = [list(c.values())[0] for c in r]
                print(" ", row_vals)

    print_view("v_fleet_daily_summary", "SELECT calendar_date, active_sites_count, fleet_total_generation_kwh, fleet_expected_generation_kwh, fleet_avg_performance_ratio, fleet_avg_capacity_factor, fleet_avg_availability_pct, fleet_total_energy_loss_kwh FROM solar_analytics.v_fleet_daily_summary ORDER BY calendar_date DESC LIMIT 5;")
    print_view("v_plant_performance_ranking", "SELECT calendar_date, site_id, site_name, daily_generation_kwh, specific_yield_kwh_kwp, performance_ratio, capacity_factor, availability_pct, peak_sun_hours FROM solar_analytics.v_plant_performance_ranking ORDER BY calendar_date DESC LIMIT 5;")
    print_view("v_energy_loss_analysis", "SELECT calendar_date, site_id, site_name, expected_generation_kwh, actual_generation_kwh, energy_loss_kwh, loss_percentage, loss_classification FROM solar_analytics.v_energy_loss_analysis ORDER BY calendar_date DESC LIMIT 5;")
    print_view("v_equipment_health", "SELECT calendar_date, site_name, equipment_id, daily_generation_kwh, operating_hours, avg_efficiency_pct, anomaly_flag, anomaly_type FROM solar_analytics.v_equipment_health ORDER BY calendar_date DESC LIMIT 5;")
    print_view("v_weather_generation_correlation", "SELECT calendar_date, site_id, daily_generation_kwh, performance_ratio, peak_sun_hours, avg_ghi_w_m2, avg_air_temp_c, avg_wind_speed_m_s FROM solar_analytics.v_weather_generation_correlation ORDER BY calendar_date DESC LIMIT 5;")


if __name__ == "__main__":
    main()
