import boto3
import time
import sys
import pyarrow.dataset as ds
import pyarrow.fs as pafs
from datetime import datetime

sys.stdout.reconfigure(line_buffering=True)

BUCKET = "solar-fleet-data-dev-dce2bda6"
WORKGROUP = "default-workgroup"
DATABASE = "dev"
REGION = "us-east-1"

s3_fs = pafs.S3FileSystem(region=REGION)
redshift_client = boto3.client("redshift-data", region_name=REGION)


def query_redshift(sql: str, desc: str = ""):
    """Execute SQL query via Redshift Data API and return results."""
    resp = redshift_client.execute_statement(
        WorkgroupName=WORKGROUP,
        Database=DATABASE,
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
        print(f"Query FAILED: {desc}\nError: {err}\nSQL:\n{sql}")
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


def main():
    print("=" * 80)
    print("STEP 1: S3 DELTA / PARQUET LAYER-TO-LAYER RECONCILIATION")
    print("=" * 80)

    # 1. Inspect Silver PV measurements
    try:
        t_pv = ds.dataset(f"{BUCKET}/silver/pv_measurements/", filesystem=s3_fs, format="parquet").to_table()
        print(f"\n[Silver PV Measurements]")
        print(f"  Total records: {t_pv.num_rows}")
        irr_nulls = t_pv["poa_irradiance_w_m2"].null_count if "poa_irradiance_w_m2" in t_pv.column_names else "N/A"
        flag_col = t_pv["data_quality_flag"].to_pylist() if "data_quality_flag" in t_pv.column_names else []
        from collections import Counter
        flag_counts = Counter(flag_col)
        print(f"  poa_irradiance_w_m2 null count: {irr_nulls} (Preserved NULLs: {irr_nulls == t_pv.num_rows})")
        print(f"  data_quality_flags: {dict(flag_counts)}")
    except Exception as e:
        print(f"  Silver PV read error: {e}")

    # 2. Inspect Gold Fact Weather Hourly Location Keys
    try:
        t_weather = ds.dataset(f"{BUCKET}/gold/facts/fact_weather_hourly/", filesystem=s3_fs, format="parquet", partitioning="hive").to_table()
        print(f"\n[Gold fact_weather_hourly]")
        print(f"  Total records: {t_weather.num_rows}")
        loc_keys = t_weather["weather_location_key"].to_pylist()
        loc_counts = Counter(loc_keys)
        print(f"  weather_location_key distribution: {dict(sorted(loc_counts.items()))}")
    except Exception as e:
        print(f"  Gold fact_weather_hourly read error: {e}")

    # 3. Inspect Gold Fact Plant Daily
    try:
        t_plant = ds.dataset(f"{BUCKET}/gold/facts/fact_plant_daily/", filesystem=s3_fs, format="parquet", partitioning="hive").to_table()
        print(f"\n[Gold fact_plant_daily]")
        print(f"  Total daily plant records: {t_plant.num_rows}")
        sample = t_plant.slice(0, 5).to_pydict()
        for k in ["site_key", "date_key", "daily_generation_kwh", "expected_generation_kwh", "performance_ratio", "specific_yield_kwh_kwp", "availability_pct"]:
            if k in sample:
                print(f"  {k}: {sample[k]}")
    except Exception as e:
        print(f"  Gold fact_plant_daily read error: {e}")

    print("\n" + "=" * 80)
    print("STEP 2: REDSHIFT ANALYTICAL VIEWS VALIDATION")
    print("=" * 80)

    # 1. v_fleet_daily_summary
    print("\n--- 1. v_fleet_daily_summary (Sample Rows) ---")
    rows = query_redshift("SELECT * FROM solar_analytics.v_fleet_daily_summary ORDER BY calendar_date DESC LIMIT 5;", "Fleet Daily Summary")
    for r in rows or []:
        print(" ", r)

    # 2. v_plant_performance_ranking (Separating Maui from Mainland)
    print("\n--- 2. v_plant_performance_ranking for Maui (site_id = '2105') ---")
    rows_maui = query_redshift("SELECT * FROM solar_analytics.v_plant_performance_ranking WHERE site_id = '2105' ORDER BY calendar_date DESC LIMIT 5;", "Maui Ranking")
    for r in rows_maui or []:
        print(" ", r)

    # 3. v_energy_loss_analysis for Maui
    print("\n--- 3. v_energy_loss_analysis for Maui (site_id = '2105') ---")
    rows_loss = query_redshift("SELECT * FROM solar_analytics.v_energy_loss_analysis WHERE site_id = '2105' ORDER BY calendar_date DESC LIMIT 5;", "Maui Energy Loss")
    for r in rows_loss or []:
        print(" ", r)

    # 4. v_equipment_health for Maui
    print("\n--- 4. v_equipment_health (Sample Rows) ---")
    rows_health = query_redshift("SELECT * FROM solar_analytics.v_equipment_health ORDER BY calendar_date DESC LIMIT 5;", "Equipment Health")
    for r in rows_health or []:
        print(" ", r)

    # 5. v_weather_generation_correlation for Maui
    print("\n--- 5. v_weather_generation_correlation for Maui (site_id = '2105') ---")
    rows_corr = query_redshift("SELECT * FROM solar_analytics.v_weather_generation_correlation WHERE site_id = '2105' ORDER BY calendar_date DESC LIMIT 5;", "Weather Correlation")
    for r in rows_corr or []:
        print(" ", r)

    print("\n" + "=" * 80)
    print("RECONCILIATION AND VALIDATION COMPLETE")
    print("=" * 80)


if __name__ == "__main__":
    main()
