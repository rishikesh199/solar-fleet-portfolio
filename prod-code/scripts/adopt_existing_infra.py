"""
Comprehensive Terraform Resource Adoption Engine for solar-fleet platform.
Queries AWS via Boto3 to inspect existing infrastructure and idempotently
imports any existing resources into the local Terraform state before apply.
"""
import argparse
import logging
import os
import subprocess
import sys
import boto3
from botocore.exceptions import ClientError

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
logger = logging.getLogger("adopt_engine")


def get_current_state_list(tf_dir: str) -> set:
    try:
        res = subprocess.run(
            ["terraform", "state", "list"],
            cwd=tf_dir,
            capture_output=True,
            text=True,
            check=False
        )
        if res.returncode == 0:
            return set(line.strip() for line in res.stdout.splitlines() if line.strip())
    except Exception as e:
        logger.warning(f"Could not read terraform state list: {e}")
    return set()


def run_terraform_import(tf_dir: str, addr: str, resource_id: str, env: str, alert_email: str) -> bool:
    cmd = [
        "terraform", "import",
        "-input=false",
        f"-var=environment={env}",
        f"-var=alert_email={alert_email}",
        addr,
        resource_id
    ]
    logger.info(f"Importing {addr} <- {resource_id}...")
    res = subprocess.run(cmd, cwd=tf_dir, capture_output=True, text=True)
    if res.returncode == 0:
        logger.info(f"[SUCCESS] Imported {addr}")
        return True
    else:
        err_msg = res.stderr.strip() or res.stdout.strip()
        logger.warning(f"[FAIL] Import failed for {addr}: {err_msg}")
        return False


def adopt_iam_roles(tf_dir: str, env: str, alert_email: str, state_list: set, project_name: str = "solar-fleet"):
    iam = boto3.client("iam")
    role_map = {
        "module.iam.aws_iam_role.glue_execution_role": f"{project_name}-glue-execution-{env}",
        "module.iam.aws_iam_role.lambda_execution_role": f"{project_name}-lambda-execution-{env}",
        "module.iam.aws_iam_role.stepfunctions_role": f"{project_name}-stepfunctions-{env}",
        "module.iam.aws_iam_role.redshift_role": f"{project_name}-redshift-{env}",
        "module.iam.aws_iam_role.lakeformation_admin": f"{project_name}-lakeformation-admin-{env}",
        "module.codebuild.aws_iam_role.codebuild_role": f"{project_name}-codebuild-execution-{env}",
    }
    for addr, role_name in role_map.items():
        if addr in state_list:
            logger.info(f"[SKIP] {addr} already tracked in state.")
            continue
        try:
            iam.get_role(RoleName=role_name)
            logger.info(f"[FOUND] IAM role {role_name} exists in AWS.")
            if run_terraform_import(tf_dir, addr, role_name, env, alert_email):
                state_list.add(addr)
        except ClientError as e:
            if e.response["Error"]["Code"] == "NoSuchEntity":
                logger.info(f"[NEW] IAM role {role_name} does not exist in AWS.")
            else:
                logger.warning(f"Error checking IAM role {role_name}: {e}")


def adopt_cloudwatch_log_groups(tf_dir: str, env: str, alert_email: str, state_list: set, project_name: str = "solar-fleet"):
    logs = boto3.client("logs")
    log_map = {
        "module.codebuild.aws_cloudwatch_log_group.codebuild": f"/aws/codebuild/{project_name}-glue4-validation-{env}",
    }
    for addr, lg_name in log_map.items():
        if addr in state_list:
            logger.info(f"[SKIP] {addr} already tracked in state.")
            continue
        try:
            res = logs.describe_log_groups(logGroupNamePrefix=lg_name)
            matched = [lg for lg in res.get("logGroups", []) if lg["logGroupName"] == lg_name]
            if matched:
                logger.info(f"[FOUND] Log group {lg_name} exists in AWS.")
                if run_terraform_import(tf_dir, addr, lg_name, env, alert_email):
                    state_list.add(addr)
            else:
                logger.info(f"[NEW] Log group {lg_name} does not exist in AWS.")
        except ClientError as e:
            logger.warning(f"Error checking log group {lg_name}: {e}")


def adopt_dynamodb(tf_dir: str, env: str, alert_email: str, state_list: set, project_name: str = "solar-fleet"):
    dynamo = boto3.client("dynamodb")
    table_map = {
        "module.dynamodb.aws_dynamodb_table.ingestion_control": f"{project_name}-ingestion-control-{env}",
        "module.dynamodb.aws_dynamodb_table.audit_log": f"{project_name}-audit-log-{env}",
    }
    for addr, tbl_name in table_map.items():
        if addr in state_list:
            logger.info(f"[SKIP] {addr} already tracked in state.")
            continue
        try:
            dynamo.describe_table(TableName=tbl_name)
            logger.info(f"[FOUND] DynamoDB table {tbl_name} exists in AWS.")
            if run_terraform_import(tf_dir, addr, tbl_name, env, alert_email):
                state_list.add(addr)
        except ClientError as e:
            if e.response["Error"]["Code"] == "ResourceNotFoundException":
                logger.info(f"[NEW] DynamoDB table {tbl_name} does not exist in AWS.")
            else:
                logger.warning(f"Error checking DynamoDB table {tbl_name}: {e}")


def adopt_glue(tf_dir: str, env: str, alert_email: str, state_list: set, account_id: str, project_name: str = "solar-fleet"):
    glue = boto3.client("glue")
    dbs = ["solar_bronze", "solar_silver", "solar_gold", "solar_ops"]
    for db_key in dbs:
        db_name = f"{db_key}_{env}"
        addr = f'module.glue.aws_glue_catalog_database.dbs["{db_key}"]'
        if addr in state_list:
            logger.info(f"[SKIP] {addr} already tracked in state.")
            continue
        try:
            glue.get_database(Name=db_name)
            import_id = f"{account_id}:{db_name}"
            logger.info(f"[FOUND] Glue database {db_name} exists in AWS.")
            if run_terraform_import(tf_dir, addr, import_id, env, alert_email):
                state_list.add(addr)
        except ClientError as e:
            if e.response["Error"]["Code"] == "EntityNotFoundException":
                logger.info(f"[NEW] Glue database {db_name} does not exist in AWS.")
            else:
                logger.warning(f"Error checking Glue database {db_name}: {e}")

    # Security configuration
    sec_name = f"{project_name}-glue-sec-{env}"
    sec_addr = "module.glue.aws_glue_security_configuration.glue_sec"
    if sec_addr not in state_list:
        try:
            glue.get_security_configuration(Name=sec_name)
            logger.info(f"[FOUND] Glue security configuration {sec_name} exists in AWS.")
            if run_terraform_import(tf_dir, sec_addr, sec_name, env, alert_email):
                state_list.add(sec_addr)
        except ClientError as e:
            if e.response["Error"]["Code"] == "EntityNotFoundException":
                logger.info(f"[NEW] Glue security configuration {sec_name} does not exist.")
            else:
                logger.warning(f"Error checking Glue security configuration: {e}")


def adopt_secrets(tf_dir: str, env: str, alert_email: str, state_list: set, project_name: str = "solar-fleet"):
    sm = boto3.client("secretsmanager")
    secret_map = {
        "module.secrets_manager.aws_secretsmanager_secret.nrel_api_key": f"{project_name}/nrel-api-key-{env}",
        "module.secrets_manager.aws_secretsmanager_secret.eia_api_key": f"{project_name}/eia-api-key-{env}",
        "module.secrets_manager.aws_secretsmanager_secret.redshift_creds": f"{project_name}/redshift-credentials-{env}",
    }
    for addr, sec_name in secret_map.items():
        if addr in state_list:
            logger.info(f"[SKIP] {addr} already tracked in state.")
            continue
        try:
            desc = sm.describe_secret(SecretId=sec_name)
            secret_arn = desc.get("ARN", sec_name)
            logger.info(f"[FOUND] Secret {sec_name} exists in AWS (ARN: {secret_arn}).")
            if run_terraform_import(tf_dir, addr, secret_arn, env, alert_email):
                state_list.add(addr)
        except ClientError as e:
            if e.response["Error"]["Code"] == "ResourceNotFoundException":
                logger.info(f"[NEW] Secret {sec_name} does not exist in AWS.")
            else:
                logger.warning(f"Error checking secret {sec_name}: {e}")


def adopt_kms(tf_dir: str, env: str, alert_email: str, state_list: set, project_name: str = "solar-fleet"):
    kms = boto3.client("kms")
    alias_name = f"alias/{project_name}-key-{env}"
    alias_addr = "module.kms.aws_kms_alias.main"
    key_addr = "module.kms.aws_kms_key.main"

    try:
        paginator = kms.get_paginator("list_aliases")
        target_key_id = None
        for page in paginator.paginate():
            for alias in page.get("Aliases", []):
                if alias.get("AliasName") == alias_name:
                    target_key_id = alias.get("TargetKeyId")
                    break
            if target_key_id:
                break

        if target_key_id:
            logger.info(f"[FOUND] KMS alias {alias_name} points to key {target_key_id}")
            if key_addr not in state_list:
                if run_terraform_import(tf_dir, key_addr, target_key_id, env, alert_email):
                    state_list.add(key_addr)
            if alias_addr not in state_list:
                if run_terraform_import(tf_dir, alias_addr, alias_name, env, alert_email):
                    state_list.add(alias_addr)
        else:
            logger.info(f"[NEW] KMS alias {alias_name} does not exist in AWS.")
    except ClientError as e:
        logger.warning(f"Error checking KMS aliases: {e}")


def main():
    parser = argparse.ArgumentParser(description="Adopt existing AWS resources into Terraform state.")
    parser.add_argument("--env", required=True, help="Target environment (dev, prod)")
    parser.add_argument("--alert-email", required=True, help="Alert email address")
    parser.add_argument("--tf-dir", default="infra/terraform", help="Path to terraform directory")
    parser.add_argument("--project-name", default="solar-fleet", help="Project name prefix")
    args = parser.parse_args()

    sts = boto3.client("sts")
    account_id = sts.get_caller_identity()["Account"]
    caller_arn = sts.get_caller_identity()["Arn"]
    logger.info(f"Starting adoption engine: account={account_id}, caller={caller_arn}, env={args.env}")

    state_list = get_current_state_list(args.tf_dir)
    logger.info(f"Initial state list contains {len(state_list)} resources.")

    adopt_kms(args.tf_dir, args.env, args.alert_email, state_list, args.project_name)
    adopt_iam_roles(args.tf_dir, args.env, args.alert_email, state_list, args.project_name)
    adopt_cloudwatch_log_groups(args.tf_dir, args.env, args.alert_email, state_list, args.project_name)
    adopt_dynamodb(args.tf_dir, args.env, args.alert_email, state_list, args.project_name)
    adopt_glue(args.tf_dir, args.env, args.alert_email, state_list, account_id, args.project_name)
    adopt_secrets(args.tf_dir, args.env, args.alert_email, state_list, args.project_name)

    logger.info(f"Adoption process finished. Total state tracked resources: {len(state_list)}")


if __name__ == "__main__":
    main()
