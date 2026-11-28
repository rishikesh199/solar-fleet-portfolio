import boto3
import io
import pyarrow.parquet as pq

s3 = boto3.client('s3', region_name='us-east-1')
bucket = 'solar-fleet-data-dev-dce2bda6'

def audit_nasa_power_silver():
    print("--- AUDITING NASA POWER SILVER (s3://.../silver/nasa_power_hourly/) ---")
    prefix = 'silver/nasa_power_hourly/'
    res = s3.list_objects_v2(Bucket=bucket, Prefix=prefix)
    parquet_keys = [o['Key'] for o in res.get('Contents', []) if o['Key'].endswith('.parquet')]
    print(f"Found {len(parquet_keys)} Parquet files under {prefix}")

    total_rows = 0
    maui_rows = 0
    hist_valid = 0
    hist_sentinel = 0
    nrt_valid = 0
    nrt_sentinel = 0

    for k in parquet_keys:
        obj = s3.get_object(Bucket=bucket, Key=k)
        table = pq.read_table(io.BytesIO(obj['Body'].read()))
        total_rows += table.num_rows

        # Filter for Maui (site_id=2105 or lat=20.8841)
        lat_col = table['latitude'].to_pylist()
        lon_col = table['longitude'].to_pylist()
        ghi_col = table['ghi_w_m2'].to_pylist() if 'ghi_w_m2' in table.column_names else [None]*table.num_rows
        src_file_col = table['source_file'].to_pylist() if 'source_file' in table.column_names else ['']*table.num_rows

        for lat, lon, ghi, src in zip(lat_col, lon_col, ghi_col, src_file_col):
            if lat is not None and abs(lat - 20.8841) < 0.01:
                maui_rows += 1
                is_historical = 'historical' in src.lower() or '2018' in src
                is_sentinel = (ghi is None or ghi in (-999.0, -99.0, -999))
                if is_historical:
                    if is_sentinel:
                        hist_sentinel += 1
                    else:
                        hist_valid += 1
                else:
                    if is_sentinel:
                        nrt_sentinel += 1
                    else:
                        nrt_valid += 1

    print(f"Total Silver NASA POWER rows: {total_rows}")
    print(f"Total Maui rows: {maui_rows}")
    print(f"Historical valid (non-sentinel): {hist_valid}")
    print(f"Historical sentinel (nullified): {hist_sentinel}")
    print(f"Near-real-time valid: {nrt_valid}")
    print(f"Near-real-time sentinel: {nrt_sentinel}")
    return {
        'total_rows': total_rows,
        'maui_rows': maui_rows,
        'hist_valid': hist_valid,
        'hist_sentinel': hist_sentinel,
        'nrt_valid': nrt_valid,
        'nrt_sentinel': nrt_sentinel
    }

def audit_eia_redshift_scaling():
    print("\n--- AUDITING EIA ROW-LEVEL SCALING IN REDSHIFT ---")
    sm = boto3.client('secretsmanager', region_name='us-east-1')
    sec_list = sm.list_secrets(Filters=[{'Key': 'name', 'Values': ['solar-fleet/redshift-credentials']}])
    secret_arn = sec_list['SecretList'][0]['ARN']
    client = boto3.client('redshift-data', region_name='us-east-1')
    workgroup = 'default-workgroup'
    database = 'dev'

    sql = """
    SELECT
        COUNT(*) as total_rows,
        MAX(ABS(generation_mwh - (generation_thousand_mwh * 1000.0))) as max_abs_diff,
        AVG(ABS(generation_mwh - (generation_thousand_mwh * 1000.0))) as avg_abs_diff,
        COUNT(CASE WHEN ABS(generation_mwh - (generation_thousand_mwh * 1000.0)) > 1e-9 THEN 1 END) as diff_exceeding_tolerance
    FROM solar_analytics.fact_eia_state_monthly;
    """
    res = client.execute_statement(WorkgroupName=workgroup, Database=database, SecretArn=secret_arn, Sql=sql)
    qid = res['Id']
    import time
    while True:
        desc = client.describe_statement(Id=qid)
        st = desc['Status']
        if st in ['FINISHED', 'FAILED', 'ABORTED']:
            break
        time.sleep(0.5)
    if st != 'FINISHED':
        raise Exception(f"EIA check failed: {desc.get('Error')}")

    res_data = client.get_statement_result(Id=qid)
    cols = [c['name'] for c in res_data['ColumnMetadata']]
    row = [list(c.values())[0] if c else None for c in res_data['Records'][0]]
    result = dict(zip(cols, row))
    print(f"EIA Scaling Results: {result}")
    return result

if __name__ == '__main__':
    nasa_res = audit_nasa_power_silver()
    eia_res = audit_eia_redshift_scaling()
