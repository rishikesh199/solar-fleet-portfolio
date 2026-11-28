import json

with open('glue_billing_reconciliation.json', 'r') as f:
    data = json.load(f)

runs = data['runs']
print(f"Total JobRun records found: {len(runs)}")

by_job = {}
by_status = {}
for r in runs:
    j = r['job_name']
    s = r['status']
    by_job[j] = by_job.get(j, 0) + 1
    by_status[s] = by_status.get(s, 0) + 1

print("\n--- Breakdown by Job Name ---")
for j, cnt in sorted(by_job.items()):
    print(f"  {j:<45}: {cnt} runs")

print("\n--- Breakdown by Status ---")
for s, cnt in sorted(by_status.items()):
    print(f"  {s:<15}: {cnt} runs")

# Reconcile unique JobRunIds
unique_ids = set(r['run_id'] for r in runs)
print(f"\nUnique JobRunIds: {len(unique_ids)}")
