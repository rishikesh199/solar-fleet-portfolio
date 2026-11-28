import requests
import json

# Check NASA POWER API configuration and availability
url = 'https://power.larc.nasa.gov/api/system/manager/parameters?community=RE'
r = requests.get(url, timeout=15)
print("Status:", r.status_code)
if r.status_code == 200:
    data = r.json()
    params = data.get('parameters', {})
    print(f"Total parameters in RE community: {len(params)}")
    
    target_params = ['ALLSKY_SFC_SW_DWN', 'CLRSKY_SFC_SW_DWN', 'T2M', 'WS2M', 'WS10M', 'WD2M', 'RH2M', 'PRECTOTCORR', 'PS']
    for p in target_params:
        if p in params:
            info = params[p]
            print(f"Parameter: {p}")
            print(f"  Name: {info.get('name')}")
            print(f"  Units: {info.get('units')}")
            print(f"  Temporal levels: {info.get('temporal')}")
            print(f"  Source: {info.get('source')}")

# Also check NASA POWER temporal metadata endpoint to get earliest and latest date boundaries
url_config = 'https://power.larc.nasa.gov/api/system/manager/configuration'
r_cfg = requests.get(url_config, timeout=15)
if r_cfg.status_code == 200:
    cfg = r_cfg.json()
    print("\n--- NASA POWER System Configuration ---")
    print(json.dumps(cfg, indent=2)[:1000])
else:
    print(f"Config endpoint returned {r_cfg.status_code}: {r_cfg.text[:200]}")
