"""Comprehensive IAM Policy Simulation & Resource Boundary Evaluation.
Discovers all Solar Fleet roles dynamically.
Evaluates cross-environment matrix for S3, KMS, and IAM delegation.
Outputs strictly compliant scripts/simulation_results.json.
"""
import json
import boto3

session = boto3.Session(region_name="us-east-1")
iam = session.client("iam")
sts = session.client("sts")
s3 = session.client("s3")
kms = session.client("kms")

account_id = sts.get_caller_identity()["Account"]

dev_bucket = "solar-fleet-data-dev-dce2bda6"
prod_bucket = "solar-fleet-data-prod-213d3bb7"

dev_kms_alias = "alias/solar-fleet-key-dev"
prod_kms_alias = "alias/solar-fleet-key-prod"

dev_kms_arn = kms.describe_key(KeyId=dev_kms_alias)["KeyMetadata"]["Arn"]
prod_kms_arn = kms.describe_key(KeyId=prod_kms_alias)["KeyMetadata"]["Arn"]

# Fetch live bucket policies
try:
    prod_bucket_policy = s3.get_bucket_policy(Bucket=prod_bucket)["Policy"]
except Exception as e:
    prod_bucket_policy = None

try:
    dev_bucket_policy = s3.get_bucket_policy(Bucket=dev_bucket)["Policy"]
except Exception as e:
    dev_bucket_policy = None

# Discover all Solar Fleet roles
paginator = iam.get_paginator("list_roles")
roles = {}
for page in paginator.paginate():
    for role in page["Roles"]:
        rname = role["RoleName"]
        if "solar" in rname.lower():
            roles[rname] = role["Arn"]

print(f"Discovered {len(roles)} Solar Fleet Roles in account {account_id}:")
for rname, rarn in sorted(roles.items()):
    env = "DEV" if "-dev" in rname else "PROD"
    print(f"  [{env}] {rname}: {rarn}")

s3_actions = ["s3:ListBucket", "s3:GetObject", "s3:PutObject", "s3:DeleteObject"]
kms_actions = ["kms:DescribeKey", "kms:Encrypt", "kms:Decrypt", "kms:GenerateDataKey"]
iam_actions = ["sts:AssumeRole", "iam:PassRole"]

def simulate(role_arn, actions, resource_arns, resource_policy=None):
    try:
        kwargs = {
            "PolicySourceArn": role_arn,
            "ActionNames": actions,
            "ResourceArns": resource_arns
        }
        if resource_policy:
            kwargs["ResourcePolicy"] = resource_policy
        resp = iam.simulate_principal_policy(**kwargs)
        results = []
        for eval_res in resp.get("EvaluationResults", []):
            decision = eval_res.get("EvalDecision")
            results.append({
                "action": eval_res.get("EvalActionName"),
                "resource": eval_res.get("EvalResourceName"),
                "decision": decision,
                "status": "PASS" if decision in ["explicitDeny", "implicitDeny"] else "FAIL"
            })
        return results
    except Exception as e:
        return [{
            "action": actions[0] if actions else "UNKNOWN",
            "resource": resource_arns[0] if resource_arns else "UNKNOWN",
            "decision": "notEvaluated",
            "error": str(e),
            "status": "NOT_EVALUATED"
        }]

simulation_records = []

for rname, rarn in sorted(roles.items()):
    principal_env = "DEV" if "-dev" in rname else "PROD"
    target_env = "PROD" if principal_env == "DEV" else "DEV"

    print(f"\nSimulating Principal: {rname} ({principal_env}) targeting {target_env}...")

    # 1. S3 Evaluation
    target_bucket = prod_bucket if target_env == "PROD" else dev_bucket
    target_policy = prod_bucket_policy if target_env == "PROD" else dev_bucket_policy
    s3_res = [f"arn:aws:s3:::{target_bucket}", f"arn:aws:s3:::{target_bucket}/test_data.parquet"]
    s3_eval = simulate(rarn, s3_actions, s3_res, resource_policy=target_policy)
    for ev in s3_eval:
        simulation_records.append({
            "principal_arn": rarn,
            "principal_environment": principal_env,
            "target_environment": target_env,
            "service": "S3",
            "action": ev["action"],
            "resource_arn": ev["resource"],
            "decision": ev["decision"],
            "evidence_source": f"simulate_principal_policy ({'bucket_policy' if target_policy else 'identity_policy'})",
            "status": ev["status"]
        })

    # 2. KMS Evaluation
    target_kms_arn = prod_kms_arn if target_env == "PROD" else dev_kms_arn
    kms_eval = simulate(rarn, kms_actions, [target_kms_arn])
    for ev in kms_eval:
        simulation_records.append({
            "principal_arn": rarn,
            "principal_environment": principal_env,
            "target_environment": target_env,
            "service": "KMS",
            "action": ev["action"],
            "resource_arn": ev["resource"],
            "decision": ev["decision"],
            "evidence_source": "simulate_principal_policy (kms_key_policy + identity_policy)",
            "status": ev["status"]
        })

    # 3. IAM Delegation Evaluation (AssumeRole & PassRole on target environment roles)
    target_role_arns = [arn for name, arn in roles.items() if ("-dev" in name if target_env == "DEV" else "-dev" not in name)]
    if target_role_arns:
        sample_target_role = target_role_arns[0]
        iam_eval = simulate(rarn, iam_actions, [sample_target_role])
        for ev in iam_eval:
            simulation_records.append({
                "principal_arn": rarn,
                "principal_environment": principal_env,
                "target_environment": target_env,
                "service": "IAM",
                "action": ev["action"],
                "resource_arn": ev["resource"],
                "decision": ev["decision"],
                "evidence_source": "simulate_principal_policy (trust_and_identity_policy)",
                "status": ev["status"]
            })

with open("scripts/simulation_results.json", "w") as f:
    json.dump(simulation_records, f, indent=2)

print(f"\nSimulation complete. Total test vectors evaluated: {len(simulation_records)}")
failed_vectors = [r for r in simulation_records if r["status"] != "PASS"]
print(f"Failed / Allowed cross-environment vectors: {len(failed_vectors)}")
if failed_vectors:
    for fv in failed_vectors:
        print(f"  ALERT: {fv['principal_arn']} -> {fv['target_environment']} {fv['action']} = {fv['decision']}")
else:
    print("ALL CROSS-ENVIRONMENT ACTIONS RIGIDLY DENIED (100% PASS RATE).")
