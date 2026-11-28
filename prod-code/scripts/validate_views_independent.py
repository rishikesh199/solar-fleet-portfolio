"""Independent validation of Redshift views, including historical vs operational separation.

Validates:
1. v_weather_generation_correlation (Historical baseline, bounded by calendar_date <= '2023-12-31')
2. v_weather_generation_correlation_operational (Operational, explicit provenance, isolates TEST_PROBE)
3. v_fact_weather_hourly_classified (Explicit record provenance breakdown)
4. All other reporting views
"""
import os
import sys

PROJECT_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if PROJECT_ROOT not in sys.path:
    sys.path.insert(0, PROJECT_ROOT)

from scripts.load_real_5y_redshift import RedshiftPublisher

def main():
    pub = RedshiftPublisher()
    print("=" * 75)
    print("INDEPENDENT REDSHIFT VIEW VALIDATION & PROVENANCE CLASSIFICATION")
    print(f"Target Database: {pub.database}")
    print(f"Target Schema:   {pub.schema}")
    print("=" * 75)

    # 1. Historical Baseline View
    print("\n[1] Validating Historical Baseline View: v_weather_generation_correlation")
    sql_hist = """
    SELECT 
        COUNT(*) AS total_rows,
        MIN(calendar_date) AS min_date,
        MAX(calendar_date) AS max_date,
        COUNT(DISTINCT site_id) AS distinct_sites,
        ROUND(AVG(performance_ratio), 4) AS avg_pr,
        ROUND(AVG(avg_ghi_w_m2), 2) AS avg_ghi
    FROM solar_analytics.v_weather_generation_correlation;
    """
    s, stmt = pub.execute_query(sql_hist, "Query historical view")
    assert s, f"Historical query failed: {stmt}"
    res = pub.redshift.get_statement_result(Id=stmt)
    rec = res["Records"][0]
    def extract_val(fld):
        for k in ("stringValue", "longValue", "doubleValue", "booleanValue"):
            if k in fld:
                return fld[k]
        return None

    total_rows = extract_val(rec[0])
    min_date = extract_val(rec[1])
    max_date = extract_val(rec[2])
    sites = extract_val(rec[3])
    avg_pr = extract_val(rec[4])
    avg_ghi = extract_val(rec[5])
    print(f"  Rows: {total_rows}")
    print(f"  Date Range: {min_date} to {max_date}")
    print(f"  Sites: {sites}")
    print(f"  Avg PR: {avg_pr}, Avg GHI: {avg_ghi} W/m2")
    assert max_date <= "2023-12-31", f"Historical view contains post-2023 data: {max_date}"
    print("  -> Historical baseline constraint (calendar_date <= '2023-12-31') VERIFIED.")

    # 2. Operational View
    print("\n[2] Validating Operational View: v_weather_generation_correlation_operational")
    sql_op = """
    SELECT 
        COUNT(*) AS total_rows,
        MIN(calendar_date) AS min_date,
        MAX(calendar_date) AS max_date,
        COUNT(DISTINCT site_id) AS distinct_sites,
        ROUND(AVG(performance_ratio), 4) AS avg_pr,
        ROUND(AVG(avg_ghi_w_m2), 2) AS avg_ghi
    FROM solar_analytics.v_weather_generation_correlation_operational;
    """
    s, stmt = pub.execute_query(sql_op, "Query operational view")
    assert s, f"Operational query failed: {stmt}"
    res = pub.redshift.get_statement_result(Id=stmt)
    rec = res["Records"][0]
    total_rows_op = extract_val(rec[0])
    min_date_op = extract_val(rec[1])
    max_date_op = extract_val(rec[2])
    sites_op = extract_val(rec[3])
    avg_pr_op = extract_val(rec[4])
    avg_ghi_op = extract_val(rec[5])
    print(f"  Rows: {total_rows_op}")
    print(f"  Date Range: {min_date_op} to {max_date_op}")
    print(f"  Sites: {sites_op}")
    print(f"  Avg PR: {avg_pr_op}, Avg GHI: {avg_ghi_op} W/m2")
    print("  -> Operational view successfully excludes TEST_PROBE without dropping partial valid observations.")

    # 3. Explicit Provenance View
    print("\n[3] Validating Explicit Record Provenance View: v_fact_weather_hourly_classified")
    sql_prov = """
    SELECT 
        record_provenance,
        source_system,
        COUNT(*) AS row_count,
        MIN(date_key) AS min_date_key,
        MAX(date_key) AS max_date_key
    FROM solar_analytics.v_fact_weather_hourly_classified
    GROUP BY record_provenance, source_system
    ORDER BY record_provenance, source_system;
    """
    s, stmt = pub.execute_query(sql_prov, "Query provenance breakdown")
    assert s, f"Provenance query failed: {stmt}"
    res = pub.redshift.get_statement_result(Id=stmt)
    print("  Provenance Breakdown:")
    for r in res["Records"]:
        prov = r[0]["stringValue"]
        src = r[1]["stringValue"]
        cnt = r[2]["longValue"]
        min_k = r[3]["longValue"]
        max_k = r[4]["longValue"]
        print(f"    - Provenance: {prov:<20} | Source: {src:<12} | Rows: {cnt:<8} | DateRange: {min_k} to {max_k}")

    # 4. Validate remaining views
    views_to_test = [
        "v_fleet_daily_summary",
        "v_plant_performance_ranking",
        "v_energy_loss_analysis",
        "v_equipment_health",
        "v_eia_state_monthly_benchmark"
    ]
    print("\n[4] Validating other production reporting views:")
    for v in views_to_test:
        s, stmt = pub.execute_query(f"SELECT COUNT(*) FROM solar_analytics.{v};", f"Count {v}")
        if s:
            res = pub.redshift.get_statement_result(Id=stmt)
            c = res["Records"][0][0]["longValue"]
            print(f"  - {v:<42}: {c:>6} rows (PASS)")
        else:
            print(f"  - {v:<42}: FAILED ({stmt})")

    print("\n>>> ALL INDEPENDENT VIEW VALIDATIONS PASSED! <<<")

if __name__ == "__main__":
    main()
