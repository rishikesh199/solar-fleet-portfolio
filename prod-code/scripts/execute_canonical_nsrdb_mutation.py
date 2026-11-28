"""Execute canonical NSRDB 2020 patch mutation and verify mathematical reconciliation.

Applies the 6,233 missing observations from delta_nsrdb_missing_2020 into
solar_analytics.fact_weather_hourly using a pure Insert-Only Anti-Join Merge (WHERE NOT EXISTS).
Validates post-insert counts across both source systems and drops disposable staging tables.
"""
import os
import sys
import time

PROJECT_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if PROJECT_ROOT not in sys.path:
    sys.path.insert(0, PROJECT_ROOT)

from scripts.load_real_5y_redshift import RedshiftPublisher


def run():
    pub = RedshiftPublisher("configs/dev.yaml")
    print(f"Connected to Redshift Serverless: {pub.workgroup} / {pub.database} / {pub.schema}")

    def q_scalar(sql, desc=""):
        ok, res = pub.execute_query(sql, desc)
        if not ok:
            raise RuntimeError(f"Query failed: {desc} -> {res}")
        records = pub.redshift.get_statement_result(Id=res)["Records"]
        val = records[0][0].get("longValue") or records[0][0].get("stringValue")
        return int(val) if str(val).isdigit() else val

    # 1. Pre-validation
    print("--- 1. PRE-MUTATION COUNT VERIFICATION ---")
    pre_fact = q_scalar("SELECT COUNT(*) FROM solar_analytics.fact_weather_hourly", "pre_fact_count")
    pre_nsrdb = q_scalar("SELECT COUNT(*) FROM solar_analytics.fact_weather_hourly WHERE source_system = 'nsrdb'", "pre_nsrdb_count")
    pre_nasa = q_scalar("SELECT COUNT(*) FROM solar_analytics.fact_weather_hourly WHERE source_system = 'nasa_power'", "pre_nasa_count")
    delta_count = q_scalar("SELECT COUNT(*) FROM solar_analytics.delta_nsrdb_missing_2020", "delta_count")
    
    print(f"Pre fact_weather_hourly count : {pre_fact}")
    print(f"Pre NSRDB count                : {pre_nsrdb}")
    print(f"Pre NASA POWER count           : {pre_nasa}")
    print(f"Delta rows to insert           : {delta_count}")

    if pre_fact != 345127 or delta_count != 6233:
        raise ValueError(f"Aborting: Unexpected pre-counts. Expected fact=345127, delta=6233. Got fact={pre_fact}, delta={delta_count}")

    # 2. Canonical Insert Transaction
    print("\n--- 2. EXECUTING PURE CANONICAL INSERT-ONLY MERGE ---")
    insert_sql = """
    INSERT INTO solar_analytics.fact_weather_hourly (
        weather_location_key, date_key, event_timestamp_utc,
        ghi_w_m2, dni_w_m2, dhi_w_m2, air_temp_c, wind_speed_m_s, relative_humidity_pct,
        surface_pressure_hpa, solar_zenith_deg, clearsky_ghi_w_m2, source_system
    )
    SELECT 
        d.weather_location_key, d.date_key, d.event_timestamp_utc,
        d.ghi_w_m2, d.dni_w_m2, d.dhi_w_m2, d.air_temp_c, d.wind_speed_m_s, d.relative_humidity_pct,
        d.surface_pressure_hpa, d.solar_zenith_deg, d.clearsky_ghi_w_m2, d.source_system
    FROM solar_analytics.delta_nsrdb_missing_2020 d
    WHERE NOT EXISTS (
        SELECT 1 FROM solar_analytics.fact_weather_hourly f
        WHERE f.weather_location_key = d.weather_location_key
          AND f.date_key = d.date_key
          AND f.event_timestamp_utc = d.event_timestamp_utc
          AND f.source_system = d.source_system
    );
    """
    ok, res = pub.execute_query(insert_sql, "canonical_insert_merge")
    if not ok:
        raise RuntimeError(f"Canonical insert failed: {res}")
    print("Canonical INSERT statement executed successfully.")

    # 3. Post-validation
    print("\n--- 3. POST-MUTATION COUNT VERIFICATION ---")
    post_fact = q_scalar("SELECT COUNT(*) FROM solar_analytics.fact_weather_hourly", "post_fact_count")
    post_nsrdb = q_scalar("SELECT COUNT(*) FROM solar_analytics.fact_weather_hourly WHERE source_system = 'nsrdb'", "post_nsrdb_count")
    post_nasa = q_scalar("SELECT COUNT(*) FROM solar_analytics.fact_weather_hourly WHERE source_system = 'nasa_power'", "post_nasa_count")

    print(f"Post fact_weather_hourly count: {post_fact} (Expected: 351360)")
    print(f"Post NSRDB count               : {post_nsrdb} (Expected: 175296)")
    print(f"Post NASA POWER count          : {post_nasa} (Expected: 176064)")

    assert post_fact == 351360, f"Expected 351360 total rows, got {post_fact}"
    assert post_nsrdb == 175296, f"Expected 175296 NSRDB rows, got {post_nsrdb}"
    assert post_nasa == 176064, f"NASA POWER count changed! Expected 176064, got {post_nasa}"

    # Check 2020 per location
    print("\n--- 4. 2020 NSRDB HOURLY COVERAGE BY LOCATION ---")
    for loc_key, loc_name in [(1, "Golden"), (2, "Denver"), (3, "Phoenix"), (4, "Maui")]:
        loc_2020 = q_scalar(f"""
            SELECT COUNT(*) FROM solar_analytics.fact_weather_hourly 
            WHERE source_system = 'nsrdb' AND weather_location_key = {loc_key}
              AND date_key BETWEEN 20200101 AND 20201231
        """, f"loc_{loc_key}_2020")
        print(f"  Location {loc_key} ({loc_name}) 2020 NSRDB hours: {loc_2020} (Expected: 8784)")
        assert loc_2020 == 8784, f"Location {loc_key} 2020 hours expected 8784, got {loc_2020}"

    # Check Feb 29 2020
    feb29_count = q_scalar("""
        SELECT COUNT(*) FROM solar_analytics.fact_weather_hourly 
        WHERE source_system = 'nsrdb' AND date_key = 20200229
    """, "feb29_nsrdb")
    print(f"\nTotal Feb 29, 2020 NSRDB observations: {feb29_count} (Expected: 96)")
    assert feb29_count == 96, f"Feb 29 count expected 96, got {feb29_count}"

    # Replay idempotency test on canonical table
    print("\n--- 5. TESTING SQL-LEVEL REPLAY IDEMPOTENCY ON CANONICAL TABLE ---")
    ok, res = pub.execute_query(insert_sql, "replay_insert_idempotency")
    if not ok:
        raise RuntimeError(f"Replay insert failed: {res}")
    
    replay_fact = q_scalar("SELECT COUNT(*) FROM solar_analytics.fact_weather_hourly", "replay_fact_count")
    print(f"Fact table row count after immediate re-execution: {replay_fact} (Unchanged: 351360)")
    assert replay_fact == 351360, f"Replay mutated fact table! Got {replay_fact}"

    # 6. Drop disposable staging tables
    print("\n--- 6. DROPPING DISPOSABLE STAGING TABLES ---")
    ok1, res1 = pub.execute_query("DROP TABLE solar_analytics.delta_nsrdb_missing_2020;", "drop_delta")
    if not ok1:
        print(f"Warning: Failed to drop delta_nsrdb_missing_2020: {res1}")
    else:
        print("Dropped solar_analytics.delta_nsrdb_missing_2020 successfully.")

    ok2, res2 = pub.execute_query("DROP TABLE solar_analytics.staging_nsrdb_patches_2020;", "drop_staging")
    if not ok2:
        print(f"Warning: Failed to drop staging_nsrdb_patches_2020: {res2}")
    else:
        print("Dropped solar_analytics.staging_nsrdb_patches_2020 successfully.")

    print("\n==================================================================")
    print("CANONICAL NSRDB MUTATION COMPLETED & CERTIFIED SUCCESSFULLY!")
    print("==================================================================")


if __name__ == "__main__":
    run()
