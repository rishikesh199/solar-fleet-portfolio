import boto3
import time
import sys

sys.stdout.reconfigure(line_buffering=True)

redshift_client = boto3.client('redshift-data', region_name='us-east-1')
WORKGROUP = "default-workgroup"
DATABASE = "dev"
SECRET_ARN = "arn:aws:secretsmanager:us-east-1:458563125213:secret:solar-fleet/redshift-credentials-dev-7DlsKj"


def query_redshift(sql: str, desc: str = ""):
    resp = redshift_client.execute_statement(
        WorkgroupName=WORKGROUP,
        Database=DATABASE,
        SecretArn=SECRET_ARN,
        Sql=sql
    )
    stmt_id = resp["Id"]
    while True:
        status_resp = redshift_client.describe_statement(Id=stmt_id)
        status = status_resp["Status"]
        if status in ("FINISHED", "FAILED", "ABORTED"):
            break
        time.sleep(1)
        
    if status != "FINISHED":
        err = status_resp.get("Error", "Unknown error")
        print(f"FAILED: {desc} -> {err}")
        return None
        
    if not status_resp.get("HasResultSet"):
        return []
        
    res = redshift_client.get_statement_result(Id=stmt_id)
    cols = [c["name"] for c in res["ColumnMetadata"]]
    rows = []
    for r in res.get("Records", []):
        row_vals = []
        for cell in r:
            val = cell.get("stringValue", cell.get("longValue", cell.get("doubleValue", cell.get("booleanValue", None))))
            if val is None and cell.get("isNull"):
                val = None
            row_vals.append(val)
        rows.append(dict(zip(cols, row_vals)))
    return rows


print("=" * 80)
print("ITEM 7: READ-ONLY QUERIES FOR MAUI BUSINESS METRICS & COVERAGE (site_key = 2105)")
print("=" * 80)

# 7a. Maui Local Dates, Generation, PR, Availability
print("\n--- 7a. Maui (site_key = 2105) Daily Plant Metrics (All Rows) ---")
q_maui = """
SELECT p.date_key,
       d.calendar_date,
       p.site_key,
       p.daily_generation_kwh,
       p.expected_generation_kwh,
       p.performance_ratio,
       p.capacity_factor,
       p.specific_yield_kwh_kwp,
       p.availability_pct,
       p.avg_irradiance_w_m2,
       p.peak_sun_hours,
       p.plant_rank
FROM solar_analytics.fact_plant_daily p
JOIN solar_analytics.dim_date d ON p.date_key = d.date_key
WHERE p.site_key = 2105
ORDER BY p.date_key;
"""
rows_maui = query_redshift(q_maui, "Maui Daily Metrics")
for r in rows_maui or []:
    print(" ", r)

# 7b. Fact Generation Interval stats
print("\n--- 7b. Maui Fact Generation Interval: POA Irradiance Nullness & Timestamp Uniqueness ---")
q_gen = """
SELECT COUNT(*) as total_intervals,
       COUNT(poa_irradiance) as non_null_poa_count,
       SUM(CASE WHEN poa_irradiance IS NULL THEN 1 ELSE 0 END) as null_poa_count,
       COUNT(DISTINCT event_timestamp_utc) as distinct_timestamps,
       MIN(event_timestamp_utc) as min_ts,
       MAX(event_timestamp_utc) as max_ts
FROM solar_analytics.fact_generation_interval
WHERE site_key = 2105;
"""
rows_gen = query_redshift(q_gen, "Generation Interval Stats")
print(" ", rows_gen)

# 7c. Daily Telemetry Coverage vs Daylight Generating Availability
print("\n--- 7c. Daily Telemetry Coverage per Local Calendar Date ---")
q_cov = """
SELECT g.date_key,
       d.calendar_date,
       COUNT(*) as interval_count,
       ROUND(COUNT(*) * 100.0 / 96.0, 2) as telemetry_coverage_pct,
       SUM(CASE WHEN g.ac_power_kw > 0 THEN 1 ELSE 0 END) as generating_intervals,
       SUM(CASE WHEN g.poa_irradiance IS NULL THEN 1 ELSE 0 END) as null_poa_intervals
FROM solar_analytics.fact_generation_interval g
JOIN solar_analytics.dim_date d ON g.date_key = d.date_key
WHERE g.site_key = 2105
GROUP BY g.date_key, d.calendar_date
ORDER BY g.date_key;
"""
rows_cov = query_redshift(q_cov, "Telemetry Coverage")
for r in rows_cov or []:
    print(" ", r)

# 7d. Energy Loss Classification for Maui
print("\n--- 7d. Maui Energy Loss & Root Cause Classification ---")
q_loss = """
SELECT l.date_key,
       d.calendar_date,
       l.actual_generation_kwh,
       l.expected_generation_kwh,
       l.energy_loss_kwh,
       l.loss_percentage,
       l.loss_classification
FROM solar_analytics.fact_energy_loss l
JOIN solar_analytics.dim_date d ON l.date_key = d.date_key
WHERE l.site_key = 2105
ORDER BY l.date_key;
"""
rows_loss = query_redshift(q_loss, "Maui Energy Loss")
for r in rows_loss or []:
    print(" ", r)

# 7e. Equipment Health & Operating Hours
print("\n--- 7e. Equipment Health for Maui (v_equipment_health) ---")
q_equip = """
SELECT calendar_date,
       site_name,
       equipment_id,
       equipment_type,
       daily_generation_kwh,
       avg_efficiency_pct,
       operating_hours,
       max_power_kw,
       anomaly_flag,
       anomaly_type
FROM solar_analytics.v_equipment_health
WHERE site_name LIKE '%MAUI%' OR site_name LIKE '%Maui%'
ORDER BY calendar_date;
"""
rows_equip = query_redshift(q_equip, "Equipment Health")
for r in rows_equip or []:
    print(" ", r)

# 7f. Cross-location Weather Joins
print("\n--- 7f. Weather vs Generation Correlation (v_weather_generation_correlation) ---")
q_cross = """
SELECT calendar_date,
       site_id,
       site_name,
       daily_generation_kwh,
       performance_ratio,
       avg_irradiance_w_m2,
       avg_ghi_w_m2,
       avg_air_temp_c,
       avg_wind_speed_m_s
FROM solar_analytics.v_weather_generation_correlation
ORDER BY calendar_date;
"""
rows_cross = query_redshift(q_cross, "Weather Generation Cross Joins")
for r in rows_cross or []:
    print(" ", r)
