"""Deep IAM and Resource Authorization Inspection Script.
Inspects all 12 Solar Fleet roles, trust policies, inline policies,
managed policies (including documents), permissions boundaries,
PassRole/AssumeRole permissions, KMS key policies, KMS grants, S3 policies, PAB.
"""
import json
import boto3

session = boto3.Session(region_name="us-east-1")
iam = session.client("iam")
s3 = session.client("s3")
kms = session.client("kms")

roles_to_inspect = [
    "solar-fleet-codebuild-execution-dev",
    "solar-fleet-glue-execution-dev",
    "solar-fleet-lakeformation-admin-dev",
    "solar-fleet-lambda-execution-dev",
    "solar-fleet-redshift-dev",
    "solar-fleet-stepfunctions-dev",
    "solar-fleet-prod-codebuild-role",
    "solar-fleet-prod-glue-execution-role",
    "solar-fleet-prod-lambda-execution-role",
    "solar-fleet-prod-operator-role",
    "solar-fleet-prod-readonly-role",
    "solar-fleet-prod-stepfunctions-role"
]

report = {
    "roles": {},
    "s3_policies": {},
    "kms_policies": {},
    "kms_grants": {}
}

# 1. Inspect IAM Roles
for rname in roles_to_inspect:
    r_data = iam.get_role(RoleName=rname)["Role"]
    role_arn = r_data["Arn"]
    trust_policy = r_data["AssumeRolePolicyDocument"]
    boundary = r_data.get("PermissionsBoundary", {})

    # Inline policies
    inlines = {}
    inline_names = iam.list_role_policies(RoleName=rname)["PolicyNames"]
    for iname in inline_names:
        inlines[iname] = iam.get_role_policy(RoleName=rname, PolicyName=iname)["PolicyDocument"]

    # Managed policies
    managed = {}
    attached = iam.list_attached_role_policies(RoleName=rname)["AttachedPolicies"]
    for att in attached:
        pol_arn = att["PolicyArn"]
        pol_name = att["PolicyName"]
        p_desc = iam.get_policy(PolicyArn=pol_arn)["Policy"]
        default_ver = p_desc["DefaultVersionId"]
        ver_doc = iam.get_policy_version(PolicyArn=pol_arn, VersionId=default_ver)["PolicyVersion"]["Document"]
        managed[pol_name] = {
            "arn": pol_arn,
            "default_version": default_ver,
            "document": ver_doc
        }

    report["roles"][rname] = {
        "arn": role_arn,
        "path": r_data["Path"],
        "create_date": str(r_data["CreateDate"]),
        "trust_policy": trust_policy,
        "permissions_boundary": boundary,
        "inline_policies": inlines,
        "attached_managed_policies": managed
    }

# 2. S3 Bucket Policies & PAB
buckets = ["solar-fleet-data-dev-dce2bda6", "solar-fleet-data-prod-213d3bb7"]
for b in buckets:
    b_report = {}
    try:
        b_report["policy"] = json.loads(s3.get_bucket_policy(Bucket=b)["Policy"])
    except Exception as e:
        b_report["policy"] = str(e)
    try:
        b_report["pab"] = s3.get_public_access_block(Bucket=b)["PublicAccessBlockConfiguration"]
    except Exception as e:
        b_report["pab"] = str(e)
    try:
        b_report["encryption"] = s3.get_bucket_encryption(Bucket=b)["ServerSideEncryptionConfiguration"]
    except Exception as e:
        b_report["encryption"] = str(e)
    report["s3_policies"][b] = b_report

# 3. KMS Policies & Grants
kms_aliases = ["alias/solar-fleet-key-dev", "alias/solar-fleet-key-prod"]
for ka in kms_aliases:
    meta = kms.describe_key(KeyId=ka)["KeyMetadata"]
    kid = meta["KeyId"]
    karn = meta["Arn"]
    k_report = {"key_id": kid, "arn": karn}
    try:
        k_report["policy"] = json.loads(kms.get_key_policy(KeyId=kid, PolicyName="default")["Policy"])
    except Exception as e:
        k_report["policy"] = str(e)

    # KMS grants pagination
    grants = []
    g_paginator = kms.get_paginator("list_grants")
    for page in g_paginator.paginate(KeyId=kid):
        grants.extend(page.get("Grants", []))
    report["kms_grants"][ka] = grants
    report["kms_policies"][ka] = k_report

with open("scripts/deep_iam_audit_dump.json", "w") as f:
    json.dump(report, f, indent=2, default=str)

print("Saved deep audit dump to scripts/deep_iam_audit_dump.json")
print("Roles inspected:", len(report["roles"]))
for rname, rinfo in report["roles"].items():
    print(f"\nRole: {rname}")
    print(f"  Trust Principals: {[s.get('Principal') for s in rinfo['trust_policy']['Statement']]}")
    print(f"  Inline Policies: {list(rinfo['inline_policies'].keys())}")
    print(f"  Managed Policies: {list(rinfo['attached_managed_policies'].keys())}")
    print(f"  Boundary: {rinfo['permissions_boundary'].get('PermissionsBoundaryArn')}")

for ka, g_list in report["kms_grants"].items():
    print(f"\nKMS Alias: {ka} -> Grants count: {len(g_list)}")
