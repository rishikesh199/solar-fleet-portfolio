"""Configuration management and platform validation.

Provides a unified, configuration-driven interface across all environments
(DEV, PROD, STAGING) ensuring zero hardcoded account IDs, bucket names, or credentials.
"""
import os
import yaml
import logging
from dataclasses import dataclass, field
from typing import Optional, Dict, Any, List
import boto3

logger = logging.getLogger(__name__)


@dataclass
class SourceConfig:
    name: str
    dataset_name: str
    enabled: bool
    source_type: str
    grain: str
    lookback_window_days: int
    primary_business_keys: List[str]
    default_date_range: Dict[str, str]
    endpoint: Optional[str] = None
    api_key_secret_name: Optional[str] = None
    upstream_bucket: Optional[str] = None
    upstream_prefix: Optional[str] = None
    product: Optional[str] = None
    community: Optional[str] = None
    frequency: Optional[str] = None


@dataclass
class StorageConfig:
    bucket_name: str
    kms_key_alias: str
    prefixes: Dict[str, str]
    kms_key_arn: Optional[str] = None


@dataclass
class DynamoDBConfig:
    control_table: str
    audit_table: str
    billing_mode: str = "PAY_PER_REQUEST"


@dataclass
class RedshiftConfig:
    workgroup_name: str
    database_name: str
    schema_name: str
    secret_name: str
    iam_role_arn: Optional[str] = None
    preserve_databases: List[str] = field(default_factory=list)
    create_resources: bool = False
    compute_sharing: bool = True
    database_status: Optional[str] = None


@dataclass
class GlueConfig:
    catalog_databases: Dict[str, str] = field(default_factory=dict)
    worker_type: str = "G.1X"
    number_of_workers: int = 2
    timeout_minutes: int = 60


@dataclass
class DQConfig:
    thresholds: Dict[str, Any]
    quarantine_action: str
    alert_sns_topic: str


@dataclass
class PipelineConfig:
    version: str
    max_retries: int
    retry_backoff_base_seconds: int
    execution_modes: List[str]
    cost_limits: Dict[str, float]
    status: Optional[str] = None


@dataclass
class PlatformConfig:
    environment: str
    aws_region: str
    aws_account_id: str
    pipeline: PipelineConfig
    storage: StorageConfig
    dynamodb: DynamoDBConfig
    redshift: RedshiftConfig
    glue: GlueConfig
    sources: Dict[str, SourceConfig]
    data_quality: DQConfig
    iam: Optional[Dict[str, str]] = None


def load_config(config_path: str, is_s3: bool = False) -> Dict[str, Any]:
    """Load YAML config from S3 or local path."""
    try:
        if is_s3 or config_path.startswith("s3://"):
            s3 = boto3.client('s3')
            bucket, key = config_path.replace("s3://", "").split("/", 1)
            response = s3.get_object(Bucket=bucket, Key=key)
            return yaml.safe_load(response['Body'])
        with open(config_path, 'r', encoding='utf-8') as f:
            return yaml.safe_load(f)
    except Exception as e:
        logger.error(f"Failed to load config from {config_path}: {e}")
        raise


def validate_config(cfg: Dict[str, Any]) -> List[str]:
    """
    Validate platform configuration against required keys, formats, and safety rules.
    Returns list of error messages (empty list if valid).
    """
    errors: List[str] = []

    # 1. Top level keys
    required_top = ["environment", "aws_region", "pipeline", "storage", "dynamodb", "redshift", "sources", "data_quality"]
    for k in required_top:
        if k not in cfg:
            errors.append(f"Missing required top-level configuration key: '{k}'")

    if errors:
        return errors

    # 2. Environment check
    if not isinstance(cfg["environment"], str) or not cfg["environment"]:
        errors.append("Invalid 'environment': must be non-empty string.")

    # 3. Storage checks
    storage = cfg.get("storage", {})
    if not storage.get("bucket_name") or "<" in storage.get("bucket_name", ""):
        errors.append("Storage 'bucket_name' is missing or contains placeholder.")
    for pfx in ["raw", "bronze", "silver", "gold_facts", "gold_dimensions", "quarantine", "audit"]:
        if pfx not in storage.get("prefixes", {}):
            errors.append(f"Storage missing required prefix mapping: '{pfx}'.")

    # 4. DynamoDB checks
    dynamo = cfg.get("dynamodb", {})
    if not dynamo.get("control_table") or "<" in dynamo.get("control_table", ""):
        errors.append("DynamoDB 'control_table' is missing or contains placeholder.")
    if not dynamo.get("audit_table") or "<" in dynamo.get("audit_table", ""):
        errors.append("DynamoDB 'audit_table' is missing or contains placeholder.")

    # 5. Redshift checks
    rs = cfg.get("redshift", {})
    if not rs.get("workgroup_name") or not rs.get("database_name") or not rs.get("schema_name"):
        errors.append("Redshift configuration missing 'workgroup_name', 'database_name', or 'schema_name'.")
    if "dev" in rs.get("preserve_databases", []) and rs.get("database_name") == "dev":
        errors.append("SAFETY VIOLATION: Redshift 'database_name' cannot be set to preserved database 'dev'.")

    # 6. Pipeline execution modes
    modes = cfg.get("pipeline", {}).get("execution_modes", [])
    expected_modes = {"bootstrap", "incremental", "backfill", "reprocess", "dry-run"}
    if not expected_modes.issubset(set(modes)):
        errors.append(f"Pipeline 'execution_modes' must contain all of: {sorted(list(expected_modes))}")

    # 7. Sources
    sources = cfg.get("sources", {})
    for src_name, s_conf in sources.items():
        if not s_conf.get("dataset_name"):
            errors.append(f"Source '{src_name}' missing 'dataset_name'.")
        if not isinstance(s_conf.get("lookback_window_days"), int):
            errors.append(f"Source '{src_name}' lookback_window_days must be an integer.")
        if not s_conf.get("primary_business_keys"):
            errors.append(f"Source '{src_name}' must specify 'primary_business_keys'.")

    # 8. Password / Secret Exposure Guard
    raw_str = yaml.dump(cfg)
    for sensitive in ["password", "secret_key", "access_key", "BEGIN RSA", "BEGIN PRIVATE"]:
        if sensitive.lower() in raw_str.lower() and not any(k in sensitive.lower() for k in ["secret_name", "kms_key"]):
            errors.append(f"SECURITY VIOLATION: Potential sensitive credential pattern detected in config: '{sensitive}'.")

    # 9. Cross-Environment Isolation Guards (Fail-Closed)
    env = cfg.get("environment", "")
    if env == "prod":
        if "-dev" in storage.get("bucket_name", ""):
            errors.append(f"CROSS-ENV VIOLATION: PROD bucket_name points to DEV ({storage.get('bucket_name')}).")
        if "-dev" in storage.get("kms_key_alias", ""):
            errors.append(f"CROSS-ENV VIOLATION: PROD kms_key_alias points to DEV ({storage.get('kms_key_alias')}).")
        if "-dev" in dynamo.get("control_table", "") or "-dev" in dynamo.get("audit_table", ""):
            errors.append("CROSS-ENV VIOLATION: PROD DynamoDB table points to DEV.")
        if rs.get("database_name") == "solar_fleet_real_5y":
            errors.append("CROSS-ENV VIOLATION: PROD Redshift database_name points to canonical DEV database solar_fleet_real_5y.")
        glue_dbs = cfg.get("glue", {}).get("catalog_databases", {})
        for cat_k, cat_v in glue_dbs.items():
            if "_dev" in cat_v or "-dev" in cat_v:
                errors.append(f"CROSS-ENV VIOLATION: PROD Glue catalog database '{cat_k}' points to DEV ({cat_v}).")

    return errors


def _filter_dataclass_kwargs(cls, d: Dict[str, Any]) -> Dict[str, Any]:
    field_names = {f.name for f in cls.__dataclass_fields__.values()}
    return {k: v for k, v in d.items() if k in field_names}


def get_platform_config(config_path: Optional[str] = None) -> PlatformConfig:
    """Load and parse typed PlatformConfig object."""
    if not config_path:
        env = os.environ.get("ENVIRONMENT", "dev")
        # Try local configs directory
        project_root = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
        candidate = os.path.join(project_root, "configs", f"{env}.yaml")
        if os.path.exists(candidate):
            config_path = candidate
        else:
            config_path = f"configs/{env}.yaml"

    raw = load_config(config_path)
    errs = validate_config(raw)
    if errs:
        raise ValueError(f"Platform configuration validation failed ({config_path}):\n - " + "\n - ".join(errs))

    src_map = {}
    for s_name, s_val in raw.get("sources", {}).items():
        src_map[s_name] = SourceConfig(
            name=s_name,
            dataset_name=s_val["dataset_name"],
            enabled=s_val.get("enabled", True),
            source_type=s_val.get("source_type", "rest_api"),
            grain=s_val.get("grain", ""),
            lookback_window_days=s_val.get("lookback_window_days", 1),
            primary_business_keys=s_val.get("primary_business_keys", []),
            default_date_range=s_val.get("default_date_range", {}),
            endpoint=s_val.get("endpoint"),
            api_key_secret_name=s_val.get("api_key_secret_name"),
            upstream_bucket=s_val.get("upstream_bucket"),
            upstream_prefix=s_val.get("upstream_prefix"),
            product=s_val.get("product"),
            community=s_val.get("community"),
            frequency=s_val.get("frequency"),
        )

    return PlatformConfig(
        environment=raw["environment"],
        aws_region=raw["aws_region"],
        aws_account_id=raw.get("aws_account_id", ""),
        pipeline=PipelineConfig(**_filter_dataclass_kwargs(PipelineConfig, raw["pipeline"])),
        storage=StorageConfig(**_filter_dataclass_kwargs(StorageConfig, raw["storage"])),
        dynamodb=DynamoDBConfig(**_filter_dataclass_kwargs(DynamoDBConfig, raw["dynamodb"])),
        redshift=RedshiftConfig(**_filter_dataclass_kwargs(RedshiftConfig, raw["redshift"])),
        glue=GlueConfig(**_filter_dataclass_kwargs(GlueConfig, raw.get("glue", {}))),
        sources=src_map,
        data_quality=DQConfig(**_filter_dataclass_kwargs(DQConfig, raw["data_quality"])),
        iam=raw.get("iam")
    )
