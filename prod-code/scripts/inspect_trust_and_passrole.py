"""Inspect AssumeRole and PassRole permissions and trust policies across all Solar Fleet roles."""
import json
import boto3

with open("scripts/deep_iam_audit_dump.json") as f:
    data = json.load(f)

print("=" * 80)
print("INSPECTING ASSUMEROLE, PASSROLE & TRUST RELATIONSHIPS ACROSS ALL 12 ROLES")
print("=" * 80)

for rname, rinfo in data["roles"].items():
    print(f"\n--- Role: {rname} ({rinfo['arn']}) ---")
    env = "DEV" if "-dev" in rname else "PROD"
    
    # 1. Trust Policy
    trust_stmts = rinfo["trust_policy"].get("Statement", [])
    for ts in trust_stmts:
        principal = ts.get("Principal")
        action = ts.get("Action")
        print(f"  [TRUST] Principal: {principal} | Action: {action}")

    # 2. Check PassRole and AssumeRole in Inline Policies
    found_delegation = False
    for iname, doc in rinfo["inline_policies"].items():
        for stmt in doc.get("Statement", []):
            actions = stmt.get("Action", [])
            if isinstance(actions, str):
                actions = [actions]
            for act in actions:
                if "assumerole" in act.lower() or "passrole" in act.lower():
                    found_delegation = True
                    eff = stmt.get("Effect")
                    res = stmt.get("Resource")
                    print(f"  [INLINE: {iname}] {act} | Effect: {eff} | Resource: {res}")

    # 3. Check PassRole and AssumeRole in Managed Policies
    for mname, minfo in rinfo["attached_managed_policies"].items():
        for stmt in minfo["document"].get("Statement", []):
            actions = stmt.get("Action", [])
            if isinstance(actions, str):
                actions = [actions]
            for act in actions:
                if "assumerole" in act.lower() or "passrole" in act.lower():
                    found_delegation = True
                    eff = stmt.get("Effect")
                    res = stmt.get("Resource")
                    print(f"  [MANAGED: {mname}] {act} | Effect: {eff} | Resource: {res}")

    if not found_delegation:
        print("  -> Zero PassRole / AssumeRole permissions configured.")

print("\n" + "=" * 80)
print("DELEGATION AUDIT COMPLETE")
print("=" * 80)
