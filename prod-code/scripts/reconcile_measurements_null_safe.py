"""Null-safe measurement reconciliation between staging_nsrdb_patches_2020 and fact_weather_hourly.

Compares all shared measurement and dimension columns across all 28,903 overlapping rows:
- GHI (ghi_w_m2)
- DNI (dni_w_m2)
- DHI (dhi_w_m2)
- Air Temperature (air_temp_c)
- Wind Speed (wind_speed_m_s)
- Relative Humidity (relative_humidity_pct)
- Surface Pressure (surface_pressure_hpa)
- Solar Zenith Angle (solar_zenith_deg)
- Clearsky GHI (clearsky_ghi_w_m2)
- Date Key (date_key)
- UTC Timestamp (event_timestamp_utc)
- Location Key (weather_location_key)

Detects:
1. Different numeric values (> 0.001)
2. NULL in staging vs populated in fact
3. Populated in staging vs NULL in fact
4. Timestamp or date_key discrepancies
"""
import os
import sys

PROJECT_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if PROJECT_ROOT not in sys.path:
    sys.path.insert(0, PROJECT_ROOT)

from scripts.load_real_5y_redshift import RedshiftPublisher

MEASUREMENT_COLS = [
    "ghi_w_m2",
    "dni_w_m2",
    "dhi_w_m2",
    "air_temp_c",
    "wind_speed_m_s",
    "relative_humidity_pct",
    "surface_pressure_hpa",
    "solar_zenith_deg",
    "clearsky_ghi_w_m2"
]

def main():
    pub = RedshiftPublisher()
    staging_tbl = f"{pub.schema}.staging_nsrdb_patches_2020"
    fact_tbl = f"{pub.schema}.fact_weather_hourly"

    print("=" * 85)
    print("NULL-SAFE MEASUREMENT RECONCILIATION ACROSS ALL OVERLAPPING ROWS")
    print(f"Staging Table: {staging_tbl}")
    print(f"Fact Table:    {fact_tbl}")
    print("=" * 85)

    # 1. Total overlap count
    overlap_sql = f"""
    SELECT COUNT(*) 
    FROM {staging_tbl} s
    JOIN {fact_tbl} f
      ON s.weather_location_key = f.weather_location_key
     AND s.event_timestamp_utc = f.event_timestamp_utc
     AND f.source_system = 'nsrdb';
    """
    s, stmt = pub.execute_query(overlap_sql, "Count overlapping rows")
    res = pub.redshift.get_statement_result(Id=stmt)
    overlap_count = int(res["Records"][0][0]["longValue"])
    print(f"\n[1] Total Overlapping Location-Hours: {overlap_count:,} (Expected: 28,903)")
    assert overlap_count == 28903, f"Expected 28903 overlapping rows, found {overlap_count}"

    # 2. Date-Key alignment
    dk_sql = f"""
    SELECT COUNT(*)
    FROM {staging_tbl} s
    JOIN {fact_tbl} f
      ON s.weather_location_key = f.weather_location_key
     AND s.event_timestamp_utc = f.event_timestamp_utc
     AND f.source_system = 'nsrdb'
    WHERE s.date_key != f.date_key;
    """
    s, stmt = pub.execute_query(dk_sql, "Check date_key discrepancies")
    res = pub.redshift.get_statement_result(Id=stmt)
    dk_diff = int(res["Records"][0][0]["longValue"])
    print(f"[2] Date-Key Discrepancies on Overlaps: {dk_diff} (Expected: 0)")
    assert dk_diff == 0, f"Found {dk_diff} date_key discrepancies!"

    # 3. Column-by-column null-safe comparison
    print("\n[3] Column-by-Column Null-Safe Measurement Breakdown:")
    print(f"{'Column Name':<25} | {'Both Populated':<15} | {'Both NULL':<12} | {'Diff Numeric':<14} | {'Staging NULL / Fact Val':<25} | {'Staging Val / Fact NULL':<25}")
    print("-" * 125)

    discrepancies_found = {}

    for col in MEASUREMENT_COLS:
        col_sql = f"""
        SELECT 
            SUM(CASE WHEN s.{col} IS NOT NULL AND f.{col} IS NOT NULL THEN 1 ELSE 0 END) AS both_populated,
            SUM(CASE WHEN s.{col} IS NULL AND f.{col} IS NULL THEN 1 ELSE 0 END) AS both_null,
            SUM(CASE WHEN s.{col} IS NOT NULL AND f.{col} IS NOT NULL AND ABS(s.{col} - f.{col}) > 0.001 THEN 1 ELSE 0 END) AS diff_val,
            SUM(CASE WHEN s.{col} IS NULL AND f.{col} IS NOT NULL THEN 1 ELSE 0 END) AS stag_null_fact_val,
            SUM(CASE WHEN s.{col} IS NOT NULL AND f.{col} IS NULL THEN 1 ELSE 0 END) AS stag_val_fact_null,
            MAX(CASE WHEN s.{col} IS NOT NULL AND f.{col} IS NOT NULL THEN ABS(s.{col} - f.{col}) ELSE 0 END) AS max_diff
        FROM {staging_tbl} s
        JOIN {fact_tbl} f
          ON s.weather_location_key = f.weather_location_key
         AND s.event_timestamp_utc = f.event_timestamp_utc
         AND f.source_system = 'nsrdb';
        """
        s, stmt = pub.execute_query(col_sql, f"Check {col}")
        res = pub.redshift.get_statement_result(Id=stmt)
        rec = res["Records"][0]
        both_pop = int(rec[0]["longValue"])
        both_null = int(rec[1]["longValue"])
        diff_val = int(rec[2]["longValue"])
        stag_null_fact_val = int(rec[3]["longValue"])
        stag_val_fact_null = int(rec[4]["longValue"])
        max_diff = float(rec[5]["doubleValue"]) if "doubleValue" in rec[5] else 0.0

        print(f"{col:<25} | {both_pop:<15} | {both_null:<12} | {diff_val:<14} | {stag_null_fact_val:<25} | {stag_val_fact_null:<25} (max diff: {max_diff:.4f})")

        if diff_val > 0 or stag_null_fact_val > 0 or stag_val_fact_null > 0:
            discrepancies_found[col] = {
                "diff_val": diff_val,
                "stag_null_fact_val": stag_null_fact_val,
                "stag_val_fact_null": stag_val_fact_null,
                "max_diff": max_diff
            }

    print("-" * 125)
    print(f"\n[4] Measurement Reconciliation Summary:")
    print(f"    Total shared measurement columns tested: {len(MEASUREMENT_COLS)}")
    print(f"    Columns with conflicting measurements:  {len(discrepancies_found)}")
    if discrepancies_found:
        print("    Discrepancy Details:")
        for col, det in discrepancies_found.items():
            print(f"      - {col}: {det}")
    else:
        print("    >>> 100% IDENTICAL ACROSS ALL 9 SHARED MEASUREMENT FIELDS ON ALL 28,903 OVERLAPPING ROWS! <<<")

if __name__ == "__main__":
    main()
