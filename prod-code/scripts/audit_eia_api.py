import boto3
import requests
import json

sm = boto3.client('secretsmanager', region_name='us-east-1')
sec = sm.get_secret_value(SecretId='solar-fleet/eia-api-key-dev')
eia_key = sec['SecretString'].strip()

# 1. Inspect route hierarchy for electricity
base_url = 'https://api.eia.gov/v2/electricity/'
r = requests.get(base_url, params={'api_key': eia_key}, timeout=15)
print("EIA /electricity/ status:", r.status_code)
if r.status_code == 200:
    d = r.json()
    resp = d.get('response', {})
    print("Available routes under /electricity/:")
    for route in resp.get('routes', []):
        print(f"  id: {route.get('id')} | name: {route.get('name')} | description: {route.get('description')}")

# 2. Inspect electric-power-operational-data route metadata
ep_url = 'https://api.eia.gov/v2/electricity/electric-power-operational-data/'
r_ep = requests.get(ep_url, params={'api_key': eia_key}, timeout=15)
print("\nEIA /electric-power-operational-data/ status:", r_ep.status_code)
if r_ep.status_code == 200:
    d = r_ep.json()
    resp = d.get('response', {})
    print("Description:", resp.get('description'))
    print("Frequencies:", resp.get('frequency'))
    print("Available facets:", [f.get('id') for f in resp.get('facets', [])])
    print("Available data fields:", resp.get('data'))
    print("Start period:", resp.get('startPeriod'), "End period:", resp.get('endPeriod'))
    
    # Check facets details
    for f in resp.get('facets', []):
        fid = f.get('id')
        if fid in ['fueltypeid', 'location', 'sectorid']:
            print(f"Facet {fid} description: {f.get('description')}")

# 3. Check metadata query with fueltypeid=SUN to get total record count for solar!
# Request length=0 to return only total count and zero data rows!
count_url = 'https://api.eia.gov/v2/electricity/electric-power-operational-data/data/'
params = {
    'api_key': eia_key,
    'frequency': 'monthly',
    'data[]': 'generation',
    'facets[fueltypeid][]': 'SUN',
    'length': 0  # Metadata only: returns total count without observation rows!
}
r_cnt = requests.get(count_url, params=params, timeout=15)
print("\nEIA Solar Monthly Metadata Query status:", r_cnt.status_code)
if r_cnt.status_code == 200:
    d = r_cnt.json()
    resp = d.get('response', {})
    print("Total Solar Monthly Records in EIA:", resp.get('total'))
    print("Date Format:", resp.get('dateFormat'))
    print("Returned data rows:", len(resp.get('data', [])))
