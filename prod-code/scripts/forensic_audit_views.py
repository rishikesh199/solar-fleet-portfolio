import boto3
import time
import json

sm = boto3.client('secretsmanager', region_name='us-east-1')
sec_list = sm.list_secrets(Filters=[{'Key': 'name', 'Values': ['solar-fleet/redshift-credentials']}])
secret_arn = sec_list['SecretList'][0]['ARN']
client = boto3.client('redshift-data', region_name='us-east-1')
workgroup = 'default-workgroup'
database = 'dev'

def execute_and_inspect(view_name, grain_columns, specific_sql=None):
    sql = specific_sql or f"SELECT * FROM solar_analytics.{view_name};"
    res = client.execute_statement(WorkgroupName=workgroup, Database=database, SecretArn=secret_arn, Sql=sql)
    qid = res['Id']
    
    while True:
        desc = client.describe_statement(Id=qid)
        st = desc['Status']
        if st in ['FINISHED', 'FAILED', 'ABORTED']:
            break
        time.sleep(0.5)
        
    print(f"\n=======================================================")
    print(f"VIEW: {view_name}")
    print(f"Statement ID: {qid}")
    print(f"Status: {st}")
    if st != 'FINISHED':
        print(f"Error: {desc.get('Error')}")
        return
        
    result = client.get_statement_result(Id=qid)
    cols = [c['name'] for c in result['ColumnMetadata']]
    rows = []
    for r in result['Records']:
        rows.append([list(v.values())[0] if not v.get('isNull') else None for v in r])
        
    total_rows = len(rows)
    print(f"Total Rows Returned: {total_rows}")
    print(f"Columns: {cols}")
    print("Sample Rows (first 3):")
    for r in rows[:3]:
        print(" ", r)
        
    # Grain & Uniqueness check
    if grain_columns:
        grain_indices = [cols.index(c) for c in grain_columns]
        keys = [tuple(r[i] for i in grain_indices) for r in rows]
        unique_keys = set(keys)
        dup_count = len(keys) - len(unique_keys)
        print(f"Grain Definition: {grain_columns}")
        print(f"Distinct Business Keys: {len(unique_keys)} / {len(keys)}")
        print(f"Duplicate Business Keys: {dup_count} (Fanout: {'NONE' if dup_count == 0 else 'DETECTED'})")
        
    # Specific view checks
    if view_name == 'v_fleet_daily_summary':
        # Check date_key / calendar_date grain
        print("Fleet daily date range:", min([r[cols.index('calendar_date')] for r in rows]), "to", max([r[cols.index('calendar_date')] for r in rows]))
        
    elif view_name == 'v_plant_performance_ranking':
        # Must include only actual telemetry-backed plants
        site_ids = set(r[cols.index('site_id')] for r in rows)
        print("Active plants in ranking:", site_ids)
        ranks = [r[cols.index('plant_rank')] for r in rows]
        print("Ranks present:", set(ranks))
        
    elif view_name == 'v_energy_loss_analysis':
        classifications = set(r[cols.index('loss_classification')] for r in rows)
        print("Loss classifications present:", classifications)
        loss_kwh = [r[cols.index('energy_loss_kwh')] for r in rows]
        print("Numeric energy loss null count:", sum(1 for v in loss_kwh if v is None), "out of", len(loss_kwh))
        
    elif view_name == 'v_equipment_health':
        efficiencies = [r[cols.index('avg_efficiency_pct')] for r in rows]
        print("Equipment health efficiencies null count:", sum(1 for v in efficiencies if v is None), "out of", len(efficiencies))
        print("Equipment IDs present:", set(r[cols.index('equipment_id')] for r in rows))
        
    elif view_name == 'v_weather_generation_correlation':
        # Check if Maui generation is matched to Maui weather
        print("Sample weather correlation rows (site, date, gen, ghi):")
        for r in rows[:5]:
            site = r[cols.index('site_name')]
            cal_date = r[cols.index('calendar_date')]
            gen = r[cols.index('daily_generation_kwh')]
            ghi = r[cols.index('avg_ghi_w_m2')]
            print(f"  Site: {site}, Date: {cal_date}, Gen: {gen}, Weather GHI: {ghi}")
            
    elif view_name == 'v_eia_state_monthly_benchmark':
        statuses = {}
        for r in rows:
            st_val = r[cols.index('comparability_status')]
            statuses[st_val] = statuses.get(st_val, 0) + 1
        print("Comparability status breakdown:", statuses)

# 1. v_fleet_daily_summary
execute_and_inspect('v_fleet_daily_summary', ['calendar_date'])

# 2. v_plant_performance_ranking
execute_and_inspect('v_plant_performance_ranking', ['calendar_date', 'site_id'])

# 3. v_energy_loss_analysis
execute_and_inspect('v_energy_loss_analysis', ['calendar_date', 'site_id'])

# 4. v_equipment_health
execute_and_inspect('v_equipment_health', ['calendar_date', 'equipment_id'])

# 5. v_weather_generation_correlation
execute_and_inspect('v_weather_generation_correlation', ['calendar_date', 'site_id'])

# 6. v_eia_state_monthly_benchmark
execute_and_inspect('v_eia_state_monthly_benchmark', ['state_code', 'year_month', 'sector_id', 'fuel_type_id'])
