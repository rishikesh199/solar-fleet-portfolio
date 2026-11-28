import boto3
from datetime import datetime, timedelta

ce = boto3.client('ce', region_name='us-east-1')
today = datetime.utcnow().strftime('%Y-%m-%d')
start = (datetime.utcnow() - timedelta(days=5)).strftime('%Y-%m-%d')

try:
    r = ce.get_cost_and_usage(
        TimePeriod={'Start': start, 'End': today},
        Granularity='DAILY',
        Metrics=['UnblendedCost'],
        GroupBy=[{'Type': 'DIMENSION', 'Key': 'SERVICE'}]
    )
    print(f"Cost Explorer Breakdown from {start} to {today}:")
    for day in r.get('ResultsByTime', []):
        d_start = day['TimePeriod']['Start']
        print(f"\nDate: {d_start}")
        for g in day.get('Groups', []):
            svc = g['Keys'][0]
            amt = float(g['Metrics']['UnblendedCost']['Amount'])
            if amt > 0.001:
                print(f"  {svc:<35}: ${amt:.4f}")
except Exception as e:
    print(f"Cost Explorer query result: {e}")
