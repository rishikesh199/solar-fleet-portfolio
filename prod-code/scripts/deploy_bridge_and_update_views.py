import boto3
import time

def run_redshift_sql(sql):
    sm = boto3.client('secretsmanager', region_name='us-east-1')
    sec_list = sm.list_secrets(Filters=[{'Key': 'name', 'Values': ['solar-fleet/redshift-credentials']}])
    secret_arn = sec_list['SecretList'][0]['ARN']
    client = boto3.client('redshift-data', region_name='us-east-1')
    workgroup = 'default-workgroup'
    database = 'dev'

    res = client.execute_statement(WorkgroupName=workgroup, Database=database, SecretArn=secret_arn, Sql=sql)
    qid = res['Id']
    while True:
        desc = client.describe_statement(Id=qid)
        st = desc['Status']
        if st in ['FINISHED', 'FAILED', 'ABORTED']:
            break
        time.sleep(0.5)
    if st != 'FINISHED':
        raise Exception(f"Query failed: {desc.get('Error')}")
    
    if desc.get('HasResultSet'):
        res_data = client.get_statement_result(Id=qid)
        cols = [c['name'] for c in res_data['ColumnMetadata']]
        rows = []
        for rec in res_data['Records']:
            row = [list(c.values())[0] if c else None for c in rec]
            rows.append(dict(zip(cols, row)))
        return rows
    return None

def main():
    print("Step 1: Creating bridge_site_weather_location table in Redshift...")
    create_table_sql = """
    CREATE TABLE IF NOT EXISTS solar_analytics.bridge_site_weather_location (
        site_key INT NOT NULL,
        weather_location_key INT NOT NULL,
        mapping_type VARCHAR(50) NOT NULL,
        distance_km FLOAT,
        effective_from TIMESTAMP NOT NULL,
        effective_to TIMESTAMP NOT NULL,
        is_current BOOLEAN NOT NULL,
        PRIMARY KEY (site_key, weather_location_key, effective_from)
    )
    DISTSTYLE ALL
    SORTKEY (site_key, is_current);
    """
    run_redshift_sql(create_table_sql)

    print("Step 2: Populating bridge table with canonical site-to-weather mappings...")
    populate_sql = """
    BEGIN TRANSACTION;
    DELETE FROM solar_analytics.bridge_site_weather_location;
    INSERT INTO solar_analytics.bridge_site_weather_location (
        site_key, weather_location_key, mapping_type, distance_km, effective_from, effective_to, is_current
    ) VALUES
        (10, 1, 'CANONICAL_PROXIMITY', 0.0, '1970-01-01 00:00:00', '9999-12-31 23:59:59', TRUE),
        (1202, 2, 'CANONICAL_PROXIMITY', 0.0, '1970-01-01 00:00:00', '9999-12-31 23:59:59', TRUE),
        (1275, 3, 'CANONICAL_PROXIMITY', 0.0, '1970-01-01 00:00:00', '9999-12-31 23:59:59', TRUE),
        (2105, 4, 'CANONICAL_PROXIMITY', 0.0, '1970-01-01 00:00:00', '9999-12-31 23:59:59', TRUE);
    COMMIT;
    """
    run_redshift_sql(populate_sql)

    count_res = run_redshift_sql("SELECT count(*) as cnt FROM solar_analytics.bridge_site_weather_location;")[0]['cnt']
    print(f"Bridge table populated with {count_res} canonical entries.")
    assert count_res == 4, f"Expected 4 mappings, got {count_res}"

    print("Step 3: Updating v_weather_generation_correlation view to use deterministic bridge join...")
    view_sql = """
    DROP VIEW IF EXISTS solar_analytics.v_weather_generation_correlation CASCADE;
    CREATE OR REPLACE VIEW solar_analytics.v_weather_generation_correlation AS
    WITH daily_weather AS (
        SELECT
            weather_location_key,
            date_key,
            ROUND(AVG(ghi_w_m2), 2) AS avg_ghi_w_m2,
            ROUND(AVG(air_temp_c), 2) AS avg_air_temp_c,
            ROUND(AVG(wind_speed_m_s), 2) AS avg_wind_speed_m_s,
            ROUND(AVG(relative_humidity_pct), 2) AS avg_humidity_pct
        FROM solar_analytics.fact_weather_hourly
        GROUP BY weather_location_key, date_key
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
    JOIN solar_analytics.dim_date d
        ON p.date_key = d.date_key
    JOIN solar_analytics.dim_site s
        ON p.site_key = s.site_key AND s.is_current = TRUE
    LEFT JOIN solar_analytics.bridge_site_weather_location b
        ON s.site_key = b.site_key AND b.is_current = TRUE
    LEFT JOIN daily_weather w
        ON p.date_key = w.date_key 
        AND w.weather_location_key = b.weather_location_key;
    """
    run_redshift_sql(view_sql)
    print("Updated v_weather_generation_correlation successfully.")

    print("Step 4: Validating view output with bridge join...")
    test_rows = run_redshift_sql("""
    SELECT 
        COUNT(*) as total_rows,
        COUNT(DISTINCT site_id || '_' || calendar_date) as distinct_grain_keys,
        COUNT(avg_ghi_w_m2) as rows_with_weather_ghi
    FROM solar_analytics.v_weather_generation_correlation;
    """)
    print("Validation metrics:", test_rows[0])
    assert test_rows[0]['total_rows'] == 21, f"Expected 21 rows, got {test_rows[0]['total_rows']}"
    assert test_rows[0]['distinct_grain_keys'] == 21, f"Expected 21 distinct keys, got {test_rows[0]['distinct_grain_keys']}"
    assert test_rows[0]['rows_with_weather_ghi'] == 21, f"Expected 21 matched weather rows, got {test_rows[0]['rows_with_weather_ghi']}"

    sample = run_redshift_sql("""
    SELECT calendar_date, site_name, daily_generation_kwh, avg_ghi_w_m2, avg_air_temp_c
    FROM solar_analytics.v_weather_generation_correlation
    ORDER BY calendar_date LIMIT 3;
    """)
    for r in sample:
        print("Sample row:", r)

if __name__ == '__main__':
    main()
