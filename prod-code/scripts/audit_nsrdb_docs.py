import requests
import re

r = requests.get('https://developer.nlr.gov/docs/solar/nsrdb/', timeout=15)
html = r.text

print("=== NSRDB DOCUMENTATION LENGTH ===")
print("Total HTML length:", len(html))

# Look for links and products
links = re.findall(r'<a[^>]+href=["\']([^"\']+)["\'][^>]*>(.*?)</a>', html, re.DOTALL | re.IGNORECASE)
print(f"Total links: {len(links)}")
for href, text in links:
    clean_text = re.sub(r'<[^>]+>', '', text).strip()
    if any(k in href.lower() or k in clean_text.lower() for k in ['psm', 'nsrdb', 'solar', 'download', 'api', 'v3', 'v4', 'interval']):
        print(f"  {clean_text} -> {href}")

# Search for product endpoints mentioned
print("\n=== SPECIFIC NSRDB ENDPOINTS ===")
endpoints = set(re.findall(r'https?://developer\.nlr\.gov/api/nsrdb/[^\s"\'<>]+', html))
for ep in sorted(endpoints):
    print("  ", ep)

# Also check for psm3 or psm4 pages
pages = set(re.findall(r'/docs/solar/nsrdb/[a-z0-9_-]+/?', html))
print("\n=== SUB-PAGES ===")
for p in sorted(pages):
    print("  ", p)
