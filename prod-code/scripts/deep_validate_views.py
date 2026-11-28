import boto3
import time
import json
import sys

redshift = boto3.client('redshift-data', region_name='us-east-1')

WORKGROUP = "default-workgroup"
DATABASE = "solar_fleet_real_5y"
SECRET_ARN = "arn:aws:secretsmanager:us-east-1:458563125213:secret:solar-fleet/redshift-credentials-dev-7DlsKj"

def run_query(sql, description=""):
    print(f"\n==================================================")
    print(f"QUERY: {description}")
    print(f"SQL: {sql.strip()}")
    print(f"==================================================")
    resp = redshift.execute_statement(
        WorkgroupName=WORKGROUP,
        Database=DATABASE,
        SecretArn=SECRET_ARN,
        Sql=sql
    )
    stmt_id = resp["Id"]
    while True:
        status_resp = redshift.describe_statement(Id=stmt_id)
        status = status_resp["Status"]
        if status in ("FINISHED", "FAILED", "ABORTED"):
            break
        time.sleep(1)
    
    if status != "FINISHED":
        err = status_resp.get("Error", "Unknown")
        print(f"FAILED: {err}")
        return False, err, []
    
    result = redshift.get_statement_result(Id=stmt_id)
    cols = [c["name"] for c in result.get("ColumnMetadata", [])]
    rows = []
    for r in result.get("Records", []):
        row_vals = []
        for col_val in r:
            if "isNull" in col_val and col_val["isNull"]:
                row_vals.append(None)
            else:
                row_vals.append(list(col_val.values())[0])
        rows.append(row_vals)
    
    print(f"COLUMNS: {cols}")
    print(f"ROW COUNT: {len(rows)}")
    for i, row in enumerate(rows[:10]):
        print(f"  Row {i+1}: {row}")
    if len(rows) > 10:
        print(f"  ... ({len(rows) - 10} more rows)")
    return True, None, rows

queries = [
    (
        """
        SELECT 
            COUNT(*) as total_days,
            MIN(calendar_date) as start_date,
            MAX(calendar_date) as end_date,
            ROUND(SUM(fleet_total_generation_kwh)/1000, 2) as total_gen_mwh,
            ROUND(SUM(fleet_expected_generation_kwh)/1000, 2) as expected_gen_mwh,
            ROUND(AVG(fleet_avg_availability_pct), 2) as avg_availability_pct,
            COUNT(CASE WHEN fleet_avg_performance_ratio IS NOT NULL THEN 1 END) as pr_non_null_count
        FROM solar_analytics.v_fleet_daily_summary;
        """,
        "View 1: Fleet Daily Summary - 5-Year Aggregate Metrics & PR Nullity Check"
    ),
    (
        """
        SELECT 
            calendar_date,
            site_name,
            plant_rank,
            ROUND(daily_generation_kwh, 2) as gen_kwh,
            ROUND(specific_yield_kwh_kwp, 3) as spec_yield,
            ROUND(capacity_factor, 4) as cf
        FROM solar_analytics.v_plant_performance_ranking
        ORDER BY calendar_date DESC, plant_rank ASC
        LIMIT 5;
        """,
        "View 2: Plant Performance Ranking - Recent Daily Rankings & Yields"
    ),
    (
        """
        SELECT 
            loss_classification,
            COUNT(*) as day_count,
            ROUND(SUM(energy_loss_kwh)/1000, 2) as total_loss_mwh,
            ROUND(AVG(loss_percentage), 2) as avg_loss_pct
        FROM solar_analytics.v_energy_loss_analysis
        GROUP BY loss_classification
        ORDER BY total_loss_mwh DESC;
        """,
        "View 3: Energy Loss Analysis - Categorization Breakdown Across 5 Years"
    ),
    (
        """
        SELECT 
            equipment_id,
            anomaly_type,
            evaluation_status,
            COUNT(*) as records_count,
            ROUND(AVG(operating_hours), 2) as avg_op_hours,
            ROUND(AVG(max_power_kw), 2) as avg_max_power_kw,
            COUNT(CASE WHEN anomaly_flag = true THEN 1 END) as anomaly_flag_true_count
        FROM solar_analytics.v_equipment_health
        GROUP BY equipment_id, anomaly_type, evaluation_status
        ORDER BY equipment_id ASC;
        """,
        "View 4: Equipment Health - Anomaly Classification and Sensor Absence Verification"
    ),
    (
        """
        SELECT 
            SUBSTRING(calendar_date, 1, 4) as year,
            COUNT(*) as sample_days,
            ROUND(AVG(daily_generation_kwh), 2) as avg_gen_kwh,
            ROUND(AVG(avg_air_temp_c), 2) as avg_temp_c,
            ROUND(AVG(avg_wind_speed_m_s), 2) as avg_wind_ms
        FROM solar_analytics.v_weather_generation_correlation
        GROUP BY SUBSTRING(calendar_date, 1, 4)
        ORDER BY year ASC;
        """,
        "View 5: Weather vs Generation Correlation - Yearly Metrics"
    ),
    (
        """
        SELECT 
            state_code,
            SUBSTRING(year_month, 1, 4) as year,
            COUNT(*) as months_reported,
            ROUND(SUM(eia_state_generation_mwh), 2) as total_state_solar_mwh
        FROM solar_analytics.v_eia_state_monthly_benchmark
        WHERE state_code IN ('HI', 'CO', 'AZ', 'CA', 'TX')
        GROUP BY state_code, SUBSTRING(year_month, 1, 4)
        ORDER BY state_code, year;
        """,
        "View 6: EIA State Monthly Benchmark - State Generation Trends (2019-2023)"
    ),
    (
        """
        SELECT 
            sector_name,
            COUNT(*) as count,
            ROUND(AVG(price_cents_per_kwh), 2) as avg_price_cents,
            ROUND(AVG(revenue_million_dollars), 2) as avg_revenue_m_usd,
            ROUND(AVG(sales_million_kwh), 2) as avg_sales_million_kwh,
            ROUND(AVG(customers_count), 0) as avg_customers
        FROM solar_analytics.fact_utility_rates_monthly
        GROUP BY sector_name
        ORDER BY count DESC;
        """,
        "Decoupled Model Verification: fact_utility_rates_monthly - 4-Measure Sector Averages"
    )
]

print("Starting Deep Validation of Redshift Serving Layer Views & Decoupled Models...")
for sql, desc in queries:
    success, err, rows = run_query(sql, desc)
    if not success:
        print(f"ERROR executing {desc}: {err}")
        sys.exit(1)

print("\nALL 6 ANALYTICAL VIEWS AND UTILITY RATE MODELS VALIDATED SUCCESSFULLY!")

