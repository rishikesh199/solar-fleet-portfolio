"""Master runner for the four-source read-only data availability audit suite.

Executes all discovery scripts sequentially to verify data availability
without downloading bulk datasets or modifying AWS cloud state.
"""
import subprocess
import sys
import os

AUDIT_DIR = os.path.dirname(os.path.abspath(__file__))
PYTHON_EXE = sys.executable

SCRIPTS = [
    ("Source 1: PVDAQ OEDI Root Check", "audit_oedi_pvdaq.py"),
    ("Source 1: PVDAQ Systems Catalog", "analyze_oedi_systems.py"),
    ("Source 1: PVDAQ Date Ranges", "inspect_oedi_dates.py"),
    ("Source 1: Maui Site 2105 Files", "inspect_maui_2105_oedi.py"),
    ("Source 2: NSRDB API Docs", "audit_nsrdb_docs.py"),
    ("Source 2: NSRDB Product & Attributes", "audit_nsrdb_products.py"),
    ("Source 3: NASA POWER Configuration", "audit_nasa_power.py"),
    ("Source 3: NASA POWER Parameters", "audit_nasa_power_params.py"),
    ("Source 4: US EIA API v2 Metadata", "audit_eia_api.py"),
    ("Canonical S3 Inventory Check", "audit_existing_s3_inventory.py"),
    ("Canonical Delta Logs Check", "audit_canonical_delta_logs.py"),
]

def main():
    print("=" * 80)
    print("STARTING FOUR-SOURCE READ-ONLY AVAILABILITY & INVENTORY AUDIT SUITE")
    print("=" * 80)
    
    passed = 0
    failed = 0
    
    for label, script_name in SCRIPTS:
        script_path = os.path.join(AUDIT_DIR, script_name)
        if not os.path.exists(script_path):
            print(f"[SKIP] {label}: {script_name} not found")
            continue
            
        print(f"\n>>> Running: {label} ({script_name})...")
        try:
            res = subprocess.run([PYTHON_EXE, script_path], capture_output=True, text=True, check=True)
            print(f"[PASS] {label}")
            # print first 3 non-empty lines of output as sample
            lines = [l for l in res.stdout.splitlines() if l.strip()]
            for l in lines[:3]:
                print(f"       {l}")
            passed += 1
        except subprocess.CalledProcessError as e:
            print(f"[FAIL] {label}: Exited with code {e.returncode}")
            if e.stderr:
                print(f"       Error: {e.stderr.strip()[:200]}")
            failed += 1
            
    print("\n" + "=" * 80)
    print(f"AUDIT SUITE COMPLETE: {passed} PASSED, {failed} FAILED")
    print("=" * 80)

if __name__ == "__main__":
    main()
