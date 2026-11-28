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
    print("Step 1: Inspecting current state of fact_equipment_performance...")
    cur_count = run_redshift_sql("SELECT count(*) as cnt FROM solar_analytics.fact_equipment_performance;")[0]['cnt']
    print(f"Current row count: {cur_count}")
    assert cur_count == 21, f"Expected 21 rows, got {cur_count}"

    print("\nStep 2: Creating staging table stg_fact_equipment_performance...")
    run_redshift_sql("DROP TABLE IF EXISTS solar_analytics.stg_fact_equipment_performance;")
    run_redshift_sql("CREATE TABLE solar_analytics.stg_fact_equipment_performance (LIKE solar_analytics.fact_equipment_performance);")

    print("\nStep 3: Populating staging table with corrected NULL efficiency and anomaly classification...")
    insert_sql = """
    INSERT INTO solar_analytics.stg_fact_equipment_performance (
        equipment_key,
        date_key,
        daily_generation_kwh,
        avg_efficiency_pct,
        operating_hours,
        max_power_kw,
        anomaly_flag,
        anomaly_type
    )
    SELECT
        equipment_key,
        date_key,
        daily_generation_kwh,
        NULL::FLOAT8 AS avg_efficiency_pct,
        operating_hours,
        max_power_kw,
        FALSE AS anomaly_flag,
        'NOT_EVALUABLE_MISSING_DC_SENSOR' AS anomaly_type
    FROM solar_analytics.fact_equipment_performance;
    """
    run_redshift_sql(insert_sql)

    stg_count = run_redshift_sql("SELECT count(*) as cnt FROM solar_analytics.stg_fact_equipment_performance;")[0]['cnt']
    print(f"Staging table row count: {stg_count}")
    assert stg_count == 21, f"Expected 21 staging rows, got {stg_count}"

    print("\nStep 4: Executing atomic transaction swap...")
    swap_sql = """
    BEGIN TRANSACTION;
    DELETE FROM solar_analytics.fact_equipment_performance;
    INSERT INTO solar_analytics.fact_equipment_performance
    SELECT * FROM solar_analytics.stg_fact_equipment_performance;
    DROP TABLE solar_analytics.stg_fact_equipment_performance;
    COMMIT;
    """
    run_redshift_sql(swap_sql)
    print("Atomic swap completed successfully.")

    print("\nStep 5: Verifying final state in fact_equipment_performance...")
    final_rows = run_redshift_sql("""
    SELECT
        count(*) as total_rows,
        count(avg_efficiency_pct) as rows_with_efficiency,
        count(case when anomaly_type = 'NOT_EVALUABLE_MISSING_DC_SENSOR' then 1 end) as missing_sensor_count,
        count(case when anomaly_flag = true then 1 end) as anomaly_flag_true_count
    FROM solar_analytics.fact_equipment_performance;
    """)
    print("Verification metrics:", final_rows[0])

    print("\nStep 6: Verifying v_equipment_health view...")
    view_rows = run_redshift_sql("""
    SELECT
        evaluation_status,
        anomaly_type,
        count(*) as count,
        avg(avg_efficiency_pct) as avg_eff
    FROM solar_analytics.v_equipment_health
    GROUP BY evaluation_status, anomaly_type;
    """)
    for r in view_rows:
        print("View summary:", r)

    sample_view = run_redshift_sql("""
    SELECT calendar_date, site_name, equipment_id, avg_efficiency_pct, anomaly_type, evaluation_status
    FROM solar_analytics.v_equipment_health
    LIMIT 3;
    """)
    for s in sample_view:
        print("Sample view row:", s)

if __name__ == '__main__':
    main()
