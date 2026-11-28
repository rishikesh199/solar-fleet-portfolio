"""Integration tests for Redshift serving layer DDL, manifest generation, and load scripts.

Verifies:
1. Manifest generation with immutable run-specific paths.
2. DDL and view consistency.
3. Fact grain merge idempotency and identical batch replay safety.
4. Partial interval batch safety (unaffected intervals preserved).
5. Corrected record in-place updates.
6. SCD2 dimension history preservation across loads.
"""
import importlib
import json
import os
import sqlite3
import pytest

publish_redshift = importlib.import_module("glue.gold.12_publish_redshift")
generate_redshift_manifest = publish_redshift.generate_redshift_manifest


@pytest.mark.integration
def test_redshift_manifest_generation(in_memory_s3):
    """Test generation of Redshift COPY manifest for exported Parquet snapshots (DEF-27, DEF-44)."""
    bucket = "solar-fleet-test-bucket"
    table_name = "fact_plant_daily"
    run_id = "test_run_123"
    file_keys = [
        f"gold/published/fact_plant_daily/run_{run_id}/data/part-00001.parquet",
        f"gold/published/fact_plant_daily/run_{run_id}/data/part-00002.parquet"
    ]

    manifest_key = generate_redshift_manifest(in_memory_s3, bucket, table_name, file_keys, run_id)
    assert manifest_key == f"gold/published/fact_plant_daily/run_{run_id}/manifest.json"

    # Verify run-specific manifest
    obj = in_memory_s3.get_object(Bucket=bucket, Key=manifest_key)
    manifest_doc = json.loads(obj["Body"].read().decode("utf-8"))
    assert "entries" in manifest_doc
    assert len(manifest_doc["entries"]) == 2
    assert manifest_doc["entries"][0]["url"] == f"s3://{bucket}/{file_keys[0]}"
    assert manifest_doc["entries"][0]["mandatory"] is True

    # Verify latest pointer manifest also exists
    latest_key = f"gold/published/{table_name}/manifest.json"
    latest_obj = in_memory_s3.get_object(Bucket=bucket, Key=latest_key)
    assert latest_obj is not None


@pytest.mark.integration
def test_redshift_ddl_and_views_consistency():
    """Verify Redshift DDL files are complete, non-empty, and consistent."""
    sql_dir = os.path.join(os.path.dirname(__file__), "..", "..", "sql", "redshift")

    # 1. Fact DDL
    with open(os.path.join(sql_dir, "create_facts.sql"), "r") as f:
        fact_sql = f.read()
    assert "fact_generation_interval" in fact_sql
    assert "fact_weather_hourly" in fact_sql
    assert "fact_plant_daily" in fact_sql
    assert "fact_energy_loss" in fact_sql
    assert "fact_equipment_performance" in fact_sql
    assert "DISTSTYLE KEY" in fact_sql

    # 2. Dimension DDL
    with open(os.path.join(sql_dir, "create_dimensions.sql"), "r") as f:
        dim_sql = f.read()
    assert "dim_date" in dim_sql
    assert "dim_site" in dim_sql
    assert "dim_equipment" in dim_sql
    assert "DISTSTYLE ALL" in dim_sql

    # 3. Load from S3 script (resolves DEF-27 and idempotent staging loads)
    with open(os.path.join(sql_dir, "load_from_s3.sql"), "r") as f:
        load_sql = f.read()
    assert "FORMAT AS PARQUET" in load_sql
    assert "MANIFEST" in load_sql
    assert "gold/published/" in load_sql
    assert "staging_fact_generation_interval" in load_sql
    assert "DELETE FROM solar_analytics.fact_generation_interval" in load_sql
    assert "DELETE FROM solar_analytics.dim_site" in load_sql

    # 4. Serving views
    with open(os.path.join(sql_dir, "create_views.sql"), "r") as f:
        views_sql = f.read()
    assert "v_fleet_daily_summary" in views_sql
    assert "v_plant_performance_ranking" in views_sql
    assert "v_energy_loss_analysis" in views_sql
    assert "v_equipment_health" in views_sql
    assert "v_weather_generation_correlation" in views_sql


@pytest.mark.integration
def test_redshift_identical_batch_replay_is_idempotent():
    """Verify that replaying the identical batch into fact_generation_interval does not duplicate rows."""
    conn = sqlite3.connect(":memory:")
    cur = conn.cursor()

    cur.execute("""
        CREATE TABLE fact_generation_interval (
            site_key INT,
            equipment_key INT,
            event_timestamp_utc TEXT,
            ac_power_kw REAL,
            energy_kwh REAL
        )
    """)

    initial_batch = [
        (10, 1, "2026-06-01 08:00:00", 25.0, 6.25),
        (10, 1, "2026-06-01 09:00:00", 50.0, 12.5),
    ]

    # Helper function simulating Redshift staging merge pattern
    def load_batch(batch_data):
        cur.execute("CREATE TEMP TABLE staging (site_key INT, equipment_key INT, event_timestamp_utc TEXT, ac_power_kw REAL, energy_kwh REAL)")
        cur.executemany("INSERT INTO staging VALUES (?, ?, ?, ?, ?)", batch_data)
        cur.execute("""
            DELETE FROM fact_generation_interval
            WHERE EXISTS (
                SELECT 1 FROM staging
                WHERE staging.site_key = fact_generation_interval.site_key
                  AND staging.event_timestamp_utc = fact_generation_interval.event_timestamp_utc
                  AND (staging.equipment_key = fact_generation_interval.equipment_key
                       OR (staging.equipment_key IS NULL AND fact_generation_interval.equipment_key IS NULL))
            )
        """)
        cur.execute("INSERT INTO fact_generation_interval SELECT * FROM staging")
        cur.execute("DROP TABLE staging")
        conn.commit()

    # Run 1: Load initial batch
    load_batch(initial_batch)
    cur.execute("SELECT COUNT(*) FROM fact_generation_interval")
    assert cur.fetchone()[0] == 2

    # Run 2: Replay identical batch
    load_batch(initial_batch)
    cur.execute("SELECT COUNT(*) FROM fact_generation_interval")
    assert cur.fetchone()[0] == 2


@pytest.mark.integration
def test_redshift_partial_interval_batch_preserves_unaffected_intervals():
    """Verify that loading a partial interval batch does NOT delete intervals outside the batch."""
    conn = sqlite3.connect(":memory:")
    cur = conn.cursor()

    cur.execute("""
        CREATE TABLE fact_generation_interval (
            site_key INT,
            equipment_key INT,
            event_timestamp_utc TEXT,
            ac_power_kw REAL,
            energy_kwh REAL
        )
    """)

    morning_intervals = [
        (10, 1, "2026-06-01 08:00:00", 20.0, 5.0),
        (10, 1, "2026-06-01 09:00:00", 40.0, 10.0),
        (10, 1, "2026-06-01 10:00:00", 60.0, 15.0),
    ]
    cur.executemany("INSERT INTO fact_generation_interval VALUES (?, ?, ?, ?, ?)", morning_intervals)
    conn.commit()

    # Midday batch arrives with 11:00 and 12:00
    midday_batch = [
        (10, 1, "2026-06-01 11:00:00", 80.0, 20.0),
        (10, 1, "2026-06-01 12:00:00", 90.0, 22.5),
    ]

    cur.execute("CREATE TEMP TABLE staging (site_key INT, equipment_key INT, event_timestamp_utc TEXT, ac_power_kw REAL, energy_kwh REAL)")
    cur.executemany("INSERT INTO staging VALUES (?, ?, ?, ?, ?)", midday_batch)
    cur.execute("""
        DELETE FROM fact_generation_interval
        WHERE EXISTS (
            SELECT 1 FROM staging
            WHERE staging.site_key = fact_generation_interval.site_key
              AND staging.event_timestamp_utc = fact_generation_interval.event_timestamp_utc
              AND (staging.equipment_key = fact_generation_interval.equipment_key
                   OR (staging.equipment_key IS NULL AND fact_generation_interval.equipment_key IS NULL))
        )
    """)
    cur.execute("INSERT INTO fact_generation_interval SELECT * FROM staging")
    cur.execute("DROP TABLE staging")
    conn.commit()

    # Check total rows and verify morning intervals were preserved
    cur.execute("SELECT COUNT(*) FROM fact_generation_interval")
    assert cur.fetchone()[0] == 5

    cur.execute("SELECT event_timestamp_utc FROM fact_generation_interval ORDER BY event_timestamp_utc")
    timestamps = [r[0] for r in cur.fetchall()]
    assert timestamps == [
        "2026-06-01 08:00:00",
        "2026-06-01 09:00:00",
        "2026-06-01 10:00:00",
        "2026-06-01 11:00:00",
        "2026-06-01 12:00:00"
    ]


@pytest.mark.integration
def test_redshift_corrected_record_updates_in_place():
    """Verify that late-arriving corrected telemetry updates the interval in-place without duplicate."""
    conn = sqlite3.connect(":memory:")
    cur = conn.cursor()

    cur.execute("""
        CREATE TABLE fact_generation_interval (
            site_key INT,
            equipment_key INT,
            event_timestamp_utc TEXT,
            ac_power_kw REAL,
            energy_kwh REAL
        )
    """)

    # Initial measurement: 50.0 kW
    cur.execute("INSERT INTO fact_generation_interval VALUES (10, 1, '2026-06-01 12:00:00', 50.0, 12.5)")
    conn.commit()

    # Corrected telemetry arrives: 75.0 kW
    corrected_batch = [
        (10, 1, "2026-06-01 12:00:00", 75.0, 18.75)
    ]

    cur.execute("CREATE TEMP TABLE staging (site_key INT, equipment_key INT, event_timestamp_utc TEXT, ac_power_kw REAL, energy_kwh REAL)")
    cur.executemany("INSERT INTO staging VALUES (?, ?, ?, ?, ?)", corrected_batch)
    cur.execute("""
        DELETE FROM fact_generation_interval
        WHERE EXISTS (
            SELECT 1 FROM staging
            WHERE staging.site_key = fact_generation_interval.site_key
              AND staging.event_timestamp_utc = fact_generation_interval.event_timestamp_utc
              AND (staging.equipment_key = fact_generation_interval.equipment_key
                   OR (staging.equipment_key IS NULL AND fact_generation_interval.equipment_key IS NULL))
        )
    """)
    cur.execute("INSERT INTO fact_generation_interval SELECT * FROM staging")
    cur.execute("DROP TABLE staging")
    conn.commit()

    cur.execute("SELECT ac_power_kw, energy_kwh FROM fact_generation_interval WHERE site_key = 10 AND event_timestamp_utc = '2026-06-01 12:00:00'")
    row = cur.fetchone()
    assert row[0] == 75.0
    assert row[1] == 18.75


@pytest.mark.integration
def test_redshift_dim_site_preserves_historical_scd2_versions():
    """Verify that merging dim_site on (site_key, effective_from) preserves historical closed versions."""
    conn = sqlite3.connect(":memory:")
    cur = conn.cursor()

    cur.execute("""
        CREATE TABLE dim_site (
            site_key INT,
            effective_from TEXT,
            effective_to TEXT,
            is_current INT,
            capacity_kw REAL
        )
    """)

    # Historical Version 1 already loaded
    cur.execute("INSERT INTO dim_site VALUES (10, '2024-01-01', '2026-06-01', 0, 100.0)")
    conn.commit()

    # Incoming batch contains both closed Version 1 and new active Version 2
    incoming_dim_site = [
        (10, "2024-01-01", "2026-06-01", 0, 100.0),
        (10, "2026-06-01", "9999-12-31", 1, 150.0),
    ]

    cur.execute("CREATE TEMP TABLE staging (site_key INT, effective_from TEXT, effective_to TEXT, is_current INT, capacity_kw REAL)")
    cur.executemany("INSERT INTO staging VALUES (?, ?, ?, ?, ?)", incoming_dim_site)
    cur.execute("""
        DELETE FROM dim_site
        WHERE EXISTS (
            SELECT 1 FROM staging
            WHERE staging.site_key = dim_site.site_key
              AND staging.effective_from = dim_site.effective_from
        )
    """)
    cur.execute("INSERT INTO dim_site SELECT * FROM staging")
    cur.execute("DROP TABLE staging")
    conn.commit()

    # Verify both versions exist
    cur.execute("SELECT COUNT(*) FROM dim_site WHERE site_key = 10")
    assert cur.fetchone()[0] == 2

    cur.execute("SELECT effective_from, is_current, capacity_kw FROM dim_site WHERE site_key = 10 ORDER BY effective_from")
    rows = cur.fetchall()
    assert rows[0] == ("2024-01-01", 0, 100.0)
    assert rows[1] == ("2026-06-01", 1, 150.0)
