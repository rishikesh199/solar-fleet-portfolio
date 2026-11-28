import requests
import re

endpoints = [
    'https://developer.nlr.gov/docs/solar/nsrdb/psm3-2-2-download/',
    'https://developer.nlr.gov/docs/solar/nsrdb/nsrdb-GOES-aggregated-v4-0-0-download/',
    'https://developer.nlr.gov/docs/solar/nsrdb/site-count/'
]

for ep in endpoints:
    print(f"\n==========================================")
    print(f"FETCHING: {ep}")
    print(f"==========================================")
    r = requests.get(ep, timeout=15)
    text = r.text
    # Strip HTML tags for readable text
    clean = re.sub(r'<[^>]+>', ' ', text)
    clean = re.sub(r'\s+', ' ', clean)
    
    # Extract key sections
    for keyword in ['available years', 'temporal', 'interval', 'attributes', 'coverage', 'extent', 'parameters', 'request url', 'url']:
        matches = [m.start() for m in re.finditer(keyword, clean, re.IGNORECASE)]
        print(f"\n--- Keyword '{keyword}' matches: {len(matches)} ---")
        for idx in matches[:3]:
            snippet = clean[max(0, idx - 100):min(len(clean), idx + 300)]
            print(f"  ...{snippet}...")
