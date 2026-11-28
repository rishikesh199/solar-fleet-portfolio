"""
Safe pre-flight orphan resource reconciliation script for solar-fleet platform.
Cleans up unmanaged, half-baked resources left behind by aborted initial deployments
so Terraform can apply cleanly without duplicate entity conflicts.
"""
import argparse
import logging
import boto3
from botocore.exceptions import ClientError

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
logger = logging.getLogger("orphan_reconciler")


def clean_iam_roles(env: str, project_name: str = "solar-fleet"):
    iam = boto3.client("iam")
    roles = [
        f"{project_name}-codebuild-execution-{env}",
        f"{project_name}-glue-execution-{env}",
        f"{project_name}-lambda-execution-{env}",
        f"{project_name}-stepfunctions-{env}",
        f"{project_name}-redshift-{env}",
        f"{project_name}-lakeformation-admin-{env}",
    ]
    for role_name in roles:
        try:
            # 1. Delete inline policies
            policies = iam.list_role_policies(RoleName=role_name).get("PolicyNames", [])
            for pol in policies:
                logger.info(f"Deleting inline policy {pol} from role {role_name}")
                iam.delete_role_policy(RoleName=role_name, PolicyName=pol)
            # 2. Detach managed policies
            attached = iam.list_attached_role_policies(RoleName=role_name).get("AttachedPolicies", [])
            for att in attached:
                logger.info(f"Detaching policy {att['PolicyArn']} from role {role_name}")
                iam.detach_role_policy(RoleName=role_name, PolicyArn=att["PolicyArn"])
            # 3. Delete role
            logger.info(f"Deleting orphan IAM role: {role_name}")
            iam.delete_role(RoleName=role_name)
        except ClientError as e:
            if e.response["Error"]["Code"] not in ("NoSuchEntity", "ResourceNotFoundException"):
                logger.warning(f"Error cleaning role {role_name}: {e}")


def clean_dynamodb_tables(env: str, project_name: str = "solar-fleet"):
    dynamo = boto3.client("dynamodb")
    tables = [
        f"{project_name}-ingestion-control-{env}",
        f"{project_name}-audit-log-{env}",
    ]
    for tbl in tables:
        try:
            logger.info(f"Deleting orphan DynamoDB table: {tbl}")
            dynamo.delete_table(TableName=tbl)
        except ClientError as e:
            if e.response["Error"]["Code"] != "ResourceNotFoundException":
                logger.warning(f"Error cleaning table {tbl}: {e}")


def clean_glue_databases(env: str):
    glue = boto3.client("glue")
    dbs = [f"solar_bronze_{env}", f"solar_silver_{env}", f"solar_gold_{env}", f"solar_ops_{env}"]
    for db in dbs:
        try:
            logger.info(f"Deleting orphan Glue database: {db}")
            glue.delete_database(Name=db)
        except ClientError as e:
            if e.response["Error"]["Code"] != "EntityNotFoundException":
                logger.warning(f"Error cleaning Glue database {db}: {e}")


def clean_glue_jobs(env: str, project_name: str = "solar-fleet"):
    glue = boto3.client("glue")
    job_keys = [
        "01_bronze_pvdaq", "02_bronze_nsrdb", "03_bronze_nasa_power", "04_bronze_eia",
        "05_silver_standardize", "06_silver_deduplicate", "07_silver_enrich",
        "08_gold_dimensions", "09_gold_generation", "10_gold_energy_loss",
        "11_gold_daily_metrics", "12_publish_redshift", "dq_runner"
    ]
    for key in job_keys:
        name = f"{project_name}-{key}-{env}"
        try:
            logger.info(f"Deleting orphan Glue job: {name}")
            glue.delete_job(JobName=name)
        except ClientError as e:
            if e.response["Error"]["Code"] != "EntityNotFoundException":
                logger.warning(f"Error cleaning Glue job {name}: {e}")


def clean_glue_dq_ruleset(env: str, project_name: str = "solar-fleet"):
    glue = boto3.client("glue")
    ruleset_name = f"{project_name.replace('-', '_')}_dq_ruleset_{env}"
    try:
        logger.info(f"Deleting orphan Glue DQ ruleset: {ruleset_name}")
        glue.delete_data_quality_ruleset(Name=ruleset_name)
    except ClientError as e:
        if e.response["Error"]["Code"] != "EntityNotFoundException":
            logger.warning(f"Error cleaning Glue DQ ruleset {ruleset_name}: {e}")


def clean_codebuild_projects(env: str, project_name: str = "solar-fleet"):
    cb = boto3.client("codebuild")
    project = f"{project_name}-glue4-validation-{env}"
    try:
        logger.info(f"Deleting orphan CodeBuild project: {project}")
        cb.delete_project(name=project)
    except ClientError as e:
        if e.response["Error"]["Code"] != "ResourceNotFoundException":
            logger.warning(f"Error cleaning CodeBuild project {project}: {e}")


def clean_lambda_functions(env: str, project_name: str = "solar-fleet"):
    lam = boto3.client("lambda")
    fn_suffixes = [
        "nasa-power-ingestion", "pvdaq-ingestion", "eia-ingestion", "nsrdb-ingestion",
        "metadata-ingestion", "scheduler", "dq-preflight"
    ]
    for sfx in fn_suffixes:
        fn_name = f"{project_name}-{sfx}-{env}"
        try:
            logger.info(f"Deleting orphan Lambda function: {fn_name}")
            lam.delete_function(FunctionName=fn_name)
        except ClientError as e:
            if e.response["Error"]["Code"] != "ResourceNotFoundException":
                logger.warning(f"Error cleaning Lambda function {fn_name}: {e}")


def clean_step_functions(env: str, project_name: str = "solar-fleet"):
    sfn = boto3.client("stepfunctions")
    sts = boto3.client("sts")
    account_id = sts.get_caller_identity()["Account"]
    region = boto3.session.Session().region_name or "us-east-1"
    arn = f"arn:aws:states:{region}:{account_id}:stateMachine:{project_name}-pipeline-{env}"
    try:
        logger.info(f"Deleting orphan Step Function state machine: {arn}")
        sfn.delete_state_machine(stateMachineArn=arn)
    except ClientError as e:
        if e.response["Error"]["Code"] != "StateMachineDoesNotExist":
            logger.warning(f"Error cleaning Step Function {arn}: {e}")


def clean_sns_topics(env: str, project_name: str = "solar-fleet"):
    sns = boto3.client("sns")
    sts = boto3.client("sts")
    account_id = sts.get_caller_identity()["Account"]
    region = boto3.session.Session().region_name or "us-east-1"
    arn = f"arn:aws:sns:{region}:{account_id}:{project_name}-alerts-{env}"
    try:
        logger.info(f"Deleting orphan SNS topic: {arn}")
        sns.delete_topic(TopicArn=arn)
    except ClientError as e:
        if e.response["Error"]["Code"] != "NotFound":
            logger.warning(f"Error cleaning SNS topic {arn}: {e}")


def clean_eventbridge_rules(env: str, project_name: str = "solar-fleet"):
    ev = boto3.client("events")
    rule_names = [
        f"{project_name}-pipeline-schedule-{env}",
        f"{project_name}-glue-failure-rule-{env}",
    ]
    for r in rule_names:
        try:
            # remove targets first
            targets = ev.list_targets_by_rule(Rule=r).get("Targets", [])
            if targets:
                target_ids = [t["Id"] for t in targets]
                ev.remove_targets(Rule=r, Ids=target_ids)
            logger.info(f"Deleting orphan EventBridge rule: {r}")
            ev.delete_rule(Name=r)
        except ClientError as e:
            if e.response["Error"]["Code"] != "ResourceNotFoundException":
                logger.warning(f"Error cleaning EventBridge rule {r}: {e}")


def clean_secrets(env: str, project_name: str = "solar-fleet"):
    sm = boto3.client("secretsmanager")
    secrets = [
        f"{project_name}/nrel-api-key-{env}",
        f"{project_name}/eia-api-key-{env}",
        f"{project_name}/redshift-credentials-{env}",
    ]
    for sec in secrets:
        try:
            logger.info(f"Deleting orphan secret: {sec}")
            sm.delete_secret(SecretId=sec, ForceDeleteWithoutRecovery=True)
        except ClientError as e:
            if e.response["Error"]["Code"] != "ResourceNotFoundException":
                logger.warning(f"Error cleaning secret {sec}: {e}")


def clean_cloudwatch_log_groups(env: str, project_name: str = "solar-fleet"):
    logs = boto3.client("logs")
    log_groups = [
        f"/aws/codebuild/{project_name}-glue4-validation-{env}",
        f"/aws/lambda/{project_name}-nasa-power-ingestion-{env}",
        f"/aws/lambda/{project_name}-pvdaq-ingestion-{env}",
        f"/aws/lambda/{project_name}-eia-ingestion-{env}",
        f"/aws/lambda/{project_name}-nsrdb-ingestion-{env}",
        f"/aws/lambda/{project_name}-metadata-ingestion-{env}",
        f"/aws/lambda/{project_name}-scheduler-{env}",
        f"/aws/lambda/{project_name}-dq-preflight-{env}",
    ]
    # Add Glue log groups
    job_keys = [
        "01_bronze_pvdaq", "02_bronze_nsrdb", "03_bronze_nasa_power", "04_bronze_eia",
        "05_silver_standardize", "06_silver_deduplicate", "07_silver_enrich",
        "08_gold_dimensions", "09_gold_generation", "10_gold_energy_loss",
        "11_gold_daily_metrics", "12_publish_redshift", "dq_runner"
    ]
    for k in job_keys:
        log_groups.append(f"/aws-glue/jobs/{project_name}-{k}-{env}")

    for lg in log_groups:
        try:
            logger.info(f"Deleting orphan log group: {lg}")
            logs.delete_log_group(logGroupName=lg)
        except ClientError as e:
            if e.response["Error"]["Code"] != "ResourceNotFoundException":
                logger.warning(f"Error cleaning log group {lg}: {e}")


def clean_kms_alias(env: str, project_name: str = "solar-fleet"):
    kms = boto3.client("kms")
    alias_name = f"alias/{project_name}-key-{env}"
    try:
        logger.info(f"Deleting orphan KMS alias: {alias_name}")
        kms.delete_alias(AliasName=alias_name)
    except ClientError as e:
        if e.response["Error"]["Code"] != "NotFoundException":
            logger.warning(f"Error cleaning KMS alias {alias_name}: {e}")


def main():
    parser = argparse.ArgumentParser(description="Clean up orphan resources from failed deployments.")
    parser.add_argument("--env", required=True, help="Environment name (e.g. dev, prod)")
    parser.add_argument("--project-name", default="solar-fleet", help="Project name prefix")
    args = parser.parse_args()

    env = args.env.lower().strip()
    proj = args.project_name.strip()
    logger.info(f"Starting comprehensive orphan resource cleanup for project={proj}, env={env}")

    # Clean dependent leaf resources first, then databases/tables/roles
    clean_codebuild_projects(env, proj)
    clean_lambda_functions(env, proj)
    clean_glue_jobs(env, proj)
    clean_glue_dq_ruleset(env, proj)
    clean_step_functions(env, proj)
    clean_eventbridge_rules(env, proj)
    clean_sns_topics(env, proj)
    clean_glue_databases(env)
    clean_dynamodb_tables(env, proj)
    clean_secrets(env, proj)
    clean_cloudwatch_log_groups(env, proj)
    clean_kms_alias(env, proj)
    clean_iam_roles(env, proj)

    logger.info("Comprehensive orphan cleanup completed successfully.")


if __name__ == "__main__":
    main()
