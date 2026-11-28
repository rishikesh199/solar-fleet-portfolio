"""Attach solar-fleet-redshift-prod IAM role to Redshift Serverless default-namespace."""
import re
import boto3

client = boto3.client("redshift-serverless", region_name="us-east-1")
ns = client.get_namespace(namespaceName="default-namespace")["namespace"]
raw_roles = ns.get("iamRoles", [])

arns = []
for r in raw_roles:
    match = re.search(r"arn:aws:iam::[0-9]+:role/[a-zA-Z0-9+=,.@_-]+", str(r))
    if match:
        arns.append(match.group(0))

prod_arn = "arn:aws:iam::458563125213:role/solar-fleet-redshift-prod"
if prod_arn not in arns:
    arns.append(prod_arn)

print(f"Current ARNs to attach: {arns}")
resp = client.update_namespace(namespaceName="default-namespace", iamRoles=arns)
print("Updated Namespace IAM Roles successfully:")
for role in resp["namespace"]["iamRoles"]:
    print(f" - {role}")
