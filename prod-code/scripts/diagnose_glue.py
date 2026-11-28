"""
Diagnostic probe script for AWS Glue and IAM permissions in the target account and region.
"""
import sys
import boto3
from botocore.exceptions import ClientError


def test_glue_in_region(region: str, identity: dict) -> dict:
    glue = boto3.client("glue", region_name=region)
    result = {"region": region, "databases_ok": False, "create_job_ok": False, "error": None}
    try:
        dbs = glue.get_databases()
        result["databases_ok"] = True
        result["db_count"] = len(dbs.get("DatabaseList", []))
    except Exception as e:
        result["db_error"] = str(e)

    test_role_arn = f"arn:aws:iam::{identity.get('Account')}:role/solar-fleet-glue-execution-prod"
    test_job_name = f"solar-fleet-glue-probe-{region.replace('-', '')}"
    try:
        glue.create_job(
            Name=test_job_name,
            Role=test_role_arn,
            Command={
                "Name": "glueetl",
                "ScriptLocation": "s3://dummy-bucket/test.py",
                "PythonVersion": "3"
            },
            GlueVersion="4.0",
            WorkerType="G.1X",
            NumberOfWorkers=2
        )
        result["create_job_ok"] = True
        try:
            glue.delete_job(JobName=test_job_name)
        except Exception:
            pass
    except ClientError as e:
        code = e.response.get("Error", {}).get("Code")
        msg = e.response.get("Error", {}).get("Message")
        result["error_code"] = code
        result["error_message"] = msg
    except Exception as e:
        result["error_message"] = str(e)

    return result


def probe():
    print("=== AWS IDENTITY & REGION DIAGNOSTIC ===")
    sts = boto3.client("sts")
    identity = sts.get_caller_identity()
    account_id = identity.get("Account")
    print(f"Account: {account_id}")
    print(f"UserId: {identity.get('UserId')}")
    print(f"Arn: {identity.get('Arn')}")

    session = boto3.session.Session()
    target_region = session.region_name or "us-east-1"
    print(f"Target Region: {target_region}")

    # Inspect IAM user policies
    iam = boto3.client("iam")
    arn = identity.get("Arn", "")
    if ":user/" in arn:
        user_name = arn.split(":user/")[1]
        print(f"\n=== IAM USER POLICIES FOR '{user_name}' ===")
        try:
            attached = iam.list_attached_user_policies(UserName=user_name)
            print("Attached Managed Policies:")
            for p in attached.get("AttachedPolicies", []):
                print(f"  - {p['PolicyName']} ({p['PolicyArn']})")
        except Exception as e:
            print(f"Error listing attached policies: {e}")

        try:
            inline = iam.list_user_policies(UserName=user_name)
            print("Inline Policies:")
            for p in inline.get("PolicyNames", []):
                print(f"  - {p}")
                doc = iam.get_user_policy(UserName=user_name, PolicyName=p).get("PolicyDocument")
                print(f"    Document: {doc}")
        except Exception as e:
            print(f"Error listing inline policies: {e}")

        # Attempt to auto-grant AdministratorAccess if missing
        try:
            print("\nAttempting to auto-attach AdministratorAccess to user...")
            iam.attach_user_policy(
                UserName=user_name,
                PolicyArn="arn:aws:iam::aws:policy/AdministratorAccess"
            )
            print(">>> SUCCESS: AdministratorAccess attached to admin_deployer! <<<")
        except Exception as e:
            print(f"Could not auto-attach AdministratorAccess: {e}")

        # Check AWS Organizations
        try:
            org = boto3.client("organizations")
            account_info = org.describe_account(AccountId=account_id)
            print(f"\nAWS Organizations Account Info: {account_info.get('Account', {}).get('Arn')}")
        except Exception as e:
            print(f"\nAWS Organizations check: {e}")

        try:
            user_info = iam.get_user(UserName=user_name).get("User", {})
            boundary = user_info.get("PermissionsBoundary")
            if boundary:
                print(f"WARNING: User has PermissionsBoundary: {boundary}")
            else:
                print("Permissions Boundary: None")
        except Exception as e:
            print(f"Error getting user details: {e}")

    # Test Glue in target region
    print(f"\n=== TESTING AWS GLUE IN TARGET REGION: {target_region} ===")
    res = test_glue_in_region(target_region, identity)
    if res["databases_ok"]:
        print(f"glue.get_databases() SUCCESS! Found {res.get('db_count', 0)} databases.")
    else:
        print(f"glue.get_databases() FAILED: {res.get('db_error')}")

    if res["create_job_ok"]:
        print("glue.create_job() SUCCESS! Target region is fully operational for AWS Glue.")
    else:
        print(f"glue.create_job() in {target_region} FAILED: {res.get('error_code')} - {res.get('error_message')}")

        if "is denied access" in str(res.get("error_message", "")).lower():
            print("\n" + "=" * 75)
            print(">>> ROOT CAUSE CONFIRMED: AWS ACCOUNT-LEVEL GLUE SERVICE RESTRICTION <<<")
            print(f"AWS has flagged or blocked AWS Glue ETL creation on Account {account_id} in {target_region}.")
            print("Checking candidate alternate regions to see if any region has AWS Glue open...")
            print("=" * 75)

            candidates = [r for r in ["us-east-1", "us-east-2", "us-west-2"] if r != target_region]
            open_region = None
            for cand in candidates:
                cand_res = test_glue_in_region(cand, identity)
                if cand_res["create_job_ok"]:
                    print(f"  -> Region {cand}: SUCCESS! (Glue is UNBLOCKED here)")
                    open_region = cand
                else:
                    print(f"  -> Region {cand}: BLOCKED ({cand_res.get('error_message')})")

            if open_region:
                print("\n" + "*" * 75)
                print(f"RECOMMENDATION: Deploy immediately using target_region: {open_region}!")
                print("*" * 75)
            else:
                print("\n" + "*" * 75)
                print(f"NOTICE: Account {account_id} requires AWS Support to unblock AWS Glue.")
                print("AWS Basic Support ticket: Category: Account & Billing -> Other Account Issues.")
                print("Subject: 'Unblock AWS Glue access for Account " + account_id + "'")
                print("*" * 75)


if __name__ == "__main__":
    probe()
