import requests
import json

temporals = ['hourly', 'daily', 'monthly', 'climatology']
base_url = 'https://power.larc.nasa.gov/api/system/manager/parameters'

for t in temporals:
    url = f"{base_url}?community=re&temporal={t}"
    r = requests.get(url, timeout=15)
    if r.status_code == 200:
        data = r.json()
        print(f"\n==========================================")
        print(f"NASA POWER Community=RE, Temporal={t.upper()}: Total Parameters = {len(data.get('parameters', {}))}")
        print(f"==========================================")
        params = data.get('parameters', {})
        sample_keys = ['ALLSKY_SFC_SW_DWN', 'CLRSKY_SFC_SW_DWN', 'T2M', 'WS2M', 'WS10M', 'WD2M', 'RH2M', 'PRECTOTCORR', 'PS']
        for k in sample_keys:
            if k in params:
                info = params[k]
                print(f"  {k}: {info.get('name')} [{info.get('units')}]")
        print("Other available solar/weather parameters in", t, ":", [p for p in list(params.keys())[:20] if p not in sample_keys])
    else:
        print(f"Error for {t}: {r.status_code}")

# Check specific parameter details (e.g. ALLSKY_SFC_SW_DWN)
r_param = requests.get('https://power.larc.nasa.gov/api/system/manager/parameters/ALLSKY_SFC_SW_DWN', timeout=15)
if r_param.status_code == 200:
    print("\n--- ALLSKY_SFC_SW_DWN Parameter Details ---")
    print(json.dumps(r_param.json(), indent=2))

# Also check temporal API date boundaries by inspecting temporal metadata or swagger
r_temporal_api = requests.get('https://power.larc.nasa.gov/api/temporal/openapi.json', timeout=15)
if r_temporal_api.status_code == 200:
    print("\n--- Temporal API Spec available ---")
    t_d = r_temporal_api.json()
    print("Version:", t_d.get('info', {}).get('version'))
    print("Paths:", list(t_d.get('paths', {}).keys()))
