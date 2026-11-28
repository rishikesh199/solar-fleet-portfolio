import hashlib

# Simulate 100 sites, 50 inverters each = 5,000 inverters
buckets = [0] * 16

for site_idx in range(1, 101):
    site_id = "10" if site_idx == 1 else ("1202" if site_idx == 2 else ("1275" if site_idx == 3 else ("2105" if site_idx == 4 else f"SYN_SITE_{site_idx:04d}")))
    for inv_idx in range(50):
        eq_id = f"INV_{site_idx:04d}_{inv_idx:04d}"
        key = f"{site_id}_{eq_id}"
        # Murmur/xxhash emulation via 64-bit sha256 slice
        h = int(hashlib.sha256(key.encode('utf-8')).hexdigest()[:16], 16)
        b = h % 16
        buckets[b] += 1

print("Bucket Occupancy across 5,000 inverters (Target: 312.5 per bucket):")
for i, count in enumerate(buckets):
    pct = (count / 5000) * 100
    print(f"  Bucket {i:2d}: {count:4d} inverters ({pct:.2f}%)")

variance = max(buckets) - min(buckets)
print(f"Max bucket: {max(buckets)}, Min bucket: {min(buckets)}, Spread: {variance} ({variance/312.5*100:.1f}%)")
