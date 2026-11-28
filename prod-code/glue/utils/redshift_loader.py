"""Transactional Redshift staging loader, bounded Data API poller, and serving validator."""
import logging
import re
import time
from dataclasses import dataclass
from typing import Any, Callable, Dict, Iterable, List, Optional, Sequence, Tuple

logger = logging.getLogger(__name__)

_SQL_IDENT_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]{0,127}$")
_S3_BUCKET_RE = re.compile(r"^[a-z0-9][a-z0-9.-]{1,61}[a-z0-9]$")
_RUN_ID_RE = re.compile(r"^[A-Za-z0-9_.:-]{1,128}$")
_IAM_ROLE_ARN_RE = re.compile(r"^arn:aws[a-z-]*:iam::\d{12}:role/[A-Za-z0-9_+=,.@/-]+$")


def validate_sql_identifier(value: str, label: str = "identifier") -> str:
    """Validate unquoted SQL identifier (schema/table/view/column) to block SQL injection."""
    norm = str(value or "").strip()
    if not _SQL_IDENT_RE.match(norm):
        raise ValueError(f"Invalid SQL {label}: {value!r}")
    return norm


def validate_s3_bucket_name(bucket: str) -> str:
    """Validate S3 bucket name before embedding inside Redshift COPY URI."""
    norm = str(bucket or "").strip()
    if not _S3_BUCKET_RE.match(norm) or ".." in norm:
        raise ValueError(f"Invalid S3 bucket name for COPY URI: {bucket!r}")
    return norm


def validate_run_id(run_id: str) -> str:
    """Validate run_id component before embedding inside S3 manifest/prefix URI."""
    norm = str(run_id or "").strip()
    if not _RUN_ID_RE.match(norm) or ".." in norm:
        raise ValueError(f"Invalid run_id for COPY URI: {run_id!r}")
    return norm


def validate_iam_role_clause(iam_role_clause: str) -> str:
    """Validate Redshift COPY IAM_ROLE clause is either 'default' or a strict IAM role ARN."""
    norm = str(iam_role_clause or "").strip()
    if norm != "default" and not _IAM_ROLE_ARN_RE.match(norm):
        raise ValueError(f"Invalid Redshift COPY IAM_ROLE clause: {iam_role_clause!r}")
    return norm


class RedshiftLoadError(RuntimeError):
    """Base error for Redshift Data API staging load failures."""


class RedshiftStatementError(RedshiftLoadError):
    """Raised when a Redshift Data API statement enters FAILED or ABORTED state."""


class RedshiftPollingTimeoutError(RedshiftLoadError, TimeoutError):
    """Raised when Redshift Data API statement polling exceeds max_polls or timeout_seconds."""


class RedshiftValidationError(RedshiftLoadError):
    """Raised when post-load Redshift serving validation assertions fail."""


@dataclass(frozen=True)
class TableGrainSpec:
    table_name: str
    grain_columns: Tuple[str, ...]
    nullable_grain_columns: Tuple[str, ...] = ()
    required_populated: bool = True


TABLE_GRAIN_SPECS: Dict[str, TableGrainSpec] = {
    "dim_date": TableGrainSpec("dim_date", ("date_key",)),
    "dim_site": TableGrainSpec("dim_site", ("site_key", "effective_from")),
    "dim_equipment": TableGrainSpec("dim_equipment", ("equipment_key",)),
    "dim_system": TableGrainSpec("dim_system", ("system_key",)),
    "dim_source": TableGrainSpec("dim_source", ("source_key",)),
    "dim_geography": TableGrainSpec("dim_geography", ("geography_key",)),
    "dim_weather_location": TableGrainSpec("dim_weather_location", ("weather_location_key",)),
    "bridge_site_weather_location": TableGrainSpec(
        "bridge_site_weather_location",
        ("site_key", "weather_location_key", "effective_from"),
    ),
    "fact_plant_daily": TableGrainSpec("fact_plant_daily", ("site_key", "date_key")),
    "fact_generation_interval": TableGrainSpec(
        "fact_generation_interval",
        ("site_key", "equipment_key", "event_timestamp_utc"),
        nullable_grain_columns=("equipment_key",),
    ),
    "fact_weather_hourly": TableGrainSpec(
        "fact_weather_hourly",
        ("weather_location_key", "event_timestamp_utc"),
    ),
    "fact_energy_loss": TableGrainSpec("fact_energy_loss", ("site_key", "date_key")),
    "fact_equipment_performance": TableGrainSpec(
        "fact_equipment_performance",
        ("equipment_key", "date_key"),
        nullable_grain_columns=("equipment_key",),
    ),
    "fact_eia_state_monthly": TableGrainSpec(
        "fact_eia_state_monthly",
        ("state_code", "year_month", "sector_id", "fuel_type_id"),
        required_populated=False,
    ),
    "fact_utility_rates_monthly": TableGrainSpec(
        "fact_utility_rates_monthly",
        ("state_code", "year_month", "sector_id"),
        required_populated=False,
    ),
}

DEFAULT_SERVING_VIEWS: Tuple[str, ...] = (
    "v_fleet_daily_summary",
    "v_plant_performance_ranking",
    "v_energy_loss_analysis",
    "v_equipment_health",
    "v_weather_generation_correlation",
)


def resolve_workgroup_name(
    environment: str,
    explicit_workgroup: Optional[str] = None,
    secret_creds: Optional[Dict[str, Any]] = None,
) -> str:
    """Resolve the active Redshift Serverless workgroup without falling back to deleted default-workgroup."""
    if explicit_workgroup and explicit_workgroup.strip() and explicit_workgroup.strip() != "default-workgroup":
        return explicit_workgroup.strip()
    if isinstance(secret_creds, dict):
        sec_wg = str(secret_creds.get("workgroup", "")).strip()
        if sec_wg and sec_wg != "default-workgroup":
            return sec_wg
    env_norm = (environment or "prod").strip().lower()
    if env_norm == "prod":
        return "solar-fleet-prod"
    return f"solar-fleet-{env_norm}"


def poll_statement_until_done(
    client: Any,
    statement_id: str,
    max_polls: int = 120,
    poll_interval_seconds: float = 2.0,
    timeout_seconds: float = 300.0,
    sleep_fn: Callable[[float], None] = time.sleep,
    monotonic_fn: Callable[[], float] = time.monotonic,
) -> Dict[str, Any]:
    """Poll Redshift Data API describe_statement with hard bounds on poll count and wall-clock time."""
    if max_polls <= 0:
        raise ValueError("max_polls must be >= 1")
    if timeout_seconds <= 0:
        raise ValueError("timeout_seconds must be > 0")

    start_ts = monotonic_fn()
    last_status = "UNKNOWN"

    for attempt in range(1, max_polls + 1):
        desc = client.describe_statement(Id=statement_id)
        last_status = str(desc.get("Status", "UNKNOWN")).upper()

        if last_status == "FINISHED":
            return desc
        if last_status in ("FAILED", "ABORTED"):
            err = desc.get("Error") or "Unknown Redshift Data API execution error"
            raise RedshiftStatementError(
                f"Redshift statement {statement_id} terminated with status {last_status}: {err}"
            )

        elapsed = monotonic_fn() - start_ts
        if elapsed >= timeout_seconds or attempt == max_polls:
            break

        remaining = max(0.0, timeout_seconds - elapsed)
        sleep_fn(min(poll_interval_seconds, remaining))

    # Best-effort server-side cancellation before failing closed
    cancel_fn = getattr(client, "cancel_statement", None)
    if callable(cancel_fn):
        try:
            cancel_fn(Id=statement_id)
        except Exception as cancel_err:
            logger.warning(f"Best-effort cancel_statement failed for {statement_id}: {cancel_err}")

    raise RedshiftPollingTimeoutError(
        f"Redshift statement {statement_id} timed out in state '{last_status}' "
        f"after {max_polls} max_polls / {timeout_seconds}s timeout."
    )


def execute_statement_bounded(
    client: Any,
    sql: str,
    database: str,
    workgroup_name: str,
    secret_arn: Optional[str] = None,
    max_polls: int = 120,
    poll_interval_seconds: float = 2.0,
    timeout_seconds: float = 300.0,
    fetch_results: bool = False,
    sleep_fn: Callable[[float], None] = time.sleep,
    monotonic_fn: Callable[[], float] = time.monotonic,
) -> Dict[str, Any]:
    """Execute one SQL statement via Redshift Data API and poll with strict bounds."""
    params: Dict[str, Any] = {
        "WorkgroupName": workgroup_name,
        "Database": database,
        "Sql": sql,
    }
    if secret_arn:
        params["SecretArn"] = secret_arn

    resp = client.execute_statement(**params)
    stmt_id = resp["Id"]
    desc = poll_statement_until_done(
        client=client,
        statement_id=stmt_id,
        max_polls=max_polls,
        poll_interval_seconds=poll_interval_seconds,
        timeout_seconds=timeout_seconds,
        sleep_fn=sleep_fn,
        monotonic_fn=monotonic_fn,
    )
    records = None
    if fetch_results or desc.get("HasResultSet"):
        res = client.get_statement_result(Id=stmt_id)
        records = res.get("Records", [])

    return {
        "statement_id": stmt_id,
        "status": desc.get("Status"),
        "duration_ns": desc.get("Duration", 0),
        "result_rows": desc.get("ResultRows", 0),
        "records": records,
    }


def _extract_scalar_int(exec_result: Dict[str, Any]) -> int:
    records = exec_result.get("records") or []
    if not records or not records[0]:
        raise RedshiftValidationError("Expected scalar integer result from Redshift query, got empty result set.")
    cell = records[0][0]
    for key in ("longValue", "doubleValue", "stringValue"):
        if key in cell and cell[key] is not None:
            return int(cell[key])
    raise RedshiftValidationError(f"Unsupported scalar cell payload: {cell}")


def build_staging_load_sql(
    table_name: str,
    bucket: str,
    run_id: str,
    schema: str = "solar_analytics",
    iam_role_clause: str = "default",
    use_manifest: bool = True,
) -> str:
    """Build non-destructive TEMP staging COPY + transactional DELETE/INSERT swap SQL."""
    spec = TABLE_GRAIN_SPECS.get(table_name)
    if spec is None:
        raise ValueError(f"Unsupported Redshift table for staging load: {table_name}")

    safe_table = validate_sql_identifier(table_name, label="table_name")
    safe_schema = validate_sql_identifier(schema, label="schema")
    safe_bucket = validate_s3_bucket_name(bucket)
    safe_run_id = validate_run_id(run_id)
    safe_iam_role = validate_iam_role_clause(iam_role_clause)

    staging_table = f"staging_{safe_table}"
    target_fqn = f"{safe_schema}.{safe_table}"
    source_uri = (
        f"s3://{safe_bucket}/gold/published/{safe_table}/run_{safe_run_id}/manifest.json"
        if use_manifest
        else f"s3://{safe_bucket}/gold/published/{safe_table}/run_{safe_run_id}/data/"
    )
    manifest_kw = "\nMANIFEST" if use_manifest else ""

    join_preds: List[str] = []
    nullable_set = set(spec.nullable_grain_columns)
    for col in spec.grain_columns:
        safe_col = validate_sql_identifier(col, label="column")
        if col in nullable_set:
            join_preds.append(
                f"({target_fqn}.{safe_col} = {staging_table}.{safe_col} "
                f"OR ({target_fqn}.{safe_col} IS NULL AND {staging_table}.{safe_col} IS NULL))"
            )
        else:
            join_preds.append(f"{target_fqn}.{safe_col} = {staging_table}.{safe_col}")
    where_clause = "\n  AND ".join(join_preds)

    iam_line = f"IAM_ROLE '{safe_iam_role}'" if safe_iam_role != "default" else "IAM_ROLE default"

    return (
        f"CREATE TEMP TABLE {staging_table} (LIKE {target_fqn});\n"
        f"COPY {staging_table}\n"
        f"FROM '{source_uri}'\n"
        f"{iam_line}\n"
        f"FORMAT AS PARQUET{manifest_kw};\n"
        f"BEGIN TRANSACTION;\n"
        f"DELETE FROM {target_fqn}\n"
        f"USING {staging_table}\n"
        f"WHERE {where_clause};\n"
        f"INSERT INTO {target_fqn}\n"
        f"SELECT * FROM {staging_table};\n"
        f"END TRANSACTION;\n"
        f"DROP TABLE {staging_table};"
    )


def validate_redshift_serving_state(
    client: Any,
    database: str,
    workgroup_name: str,
    schema: str = "solar_analytics",
    secret_arn: Optional[str] = None,
    expected_min_counts: Optional[Dict[str, int]] = None,
    tables_to_check_duplicates: Optional[Sequence[str]] = None,
    views_to_validate: Sequence[str] = DEFAULT_SERVING_VIEWS,
    max_polls: int = 60,
    poll_interval_seconds: float = 2.0,
    timeout_seconds: float = 120.0,
    sleep_fn: Callable[[float], None] = time.sleep,
    monotonic_fn: Callable[[], float] = time.monotonic,
) -> Dict[str, Any]:
    """Validate non-empty serving tables, zero duplicate grains, compiled views, and Maui 2105 null PR contract."""
    safe_schema = validate_sql_identifier(schema, label="schema")

    def _query_int(sql: str) -> int:
        res = execute_statement_bounded(
            client=client,
            sql=sql,
            database=database,
            workgroup_name=workgroup_name,
            secret_arn=secret_arn,
            max_polls=max_polls,
            poll_interval_seconds=poll_interval_seconds,
            timeout_seconds=timeout_seconds,
            fetch_results=True,
            sleep_fn=sleep_fn,
            monotonic_fn=monotonic_fn,
        )
        return _extract_scalar_int(res)

    failures: List[str] = []
    observed_counts: Dict[str, int] = {}

    min_counts = expected_min_counts or {
        name: 1 for name, spec in TABLE_GRAIN_SPECS.items() if spec.required_populated
    }
    for tbl, min_rows in min_counts.items():
        safe_tbl = validate_sql_identifier(tbl, label="table_name")
        cnt = _query_int(f"SELECT COUNT(*) FROM {safe_schema}.{safe_tbl};")
        observed_counts[safe_tbl] = cnt
        if cnt < min_rows:
            failures.append(f"Table {safe_schema}.{safe_tbl} expected >= {min_rows} rows, found {cnt}.")

    dup_tables = tables_to_check_duplicates or (
        "fact_plant_daily",
        "fact_energy_loss",
        "fact_weather_hourly",
        "fact_generation_interval",
        "fact_equipment_performance",
        "fact_eia_state_monthly",
        "fact_utility_rates_monthly",
    )
    duplicate_counts: Dict[str, int] = {}
    for tbl in dup_tables:
        if tbl not in TABLE_GRAIN_SPECS:
            raise ValueError(f"Unsupported Redshift table for duplicate check: {tbl!r}")
        spec = TABLE_GRAIN_SPECS[tbl]
        safe_tbl = validate_sql_identifier(tbl, label="table_name")
        cols_csv = ", ".join(validate_sql_identifier(c, label="column") for c in spec.grain_columns)
        dup_sql = (
            f"SELECT COUNT(*) FROM ("
            f"SELECT {cols_csv} FROM {safe_schema}.{safe_tbl} GROUP BY {cols_csv} HAVING COUNT(*) > 1"
            f") d;"
        )
        dups = _query_int(dup_sql)
        duplicate_counts[safe_tbl] = dups
        if dups > 0:
            failures.append(f"Duplicate grain keys detected in {safe_schema}.{safe_tbl}: {dups} duplicate groups.")

    # Maui Site 2105 has zero POA pyranometer -> performance_ratio MUST remain NULL
    maui_non_null_pr = _query_int(
        f"SELECT COUNT(*) FROM {safe_schema}.fact_plant_daily f "
        f"JOIN {safe_schema}.dim_site s ON f.site_key = s.site_key "
        f"WHERE s.site_id = '2105' AND f.performance_ratio IS NOT NULL;"
    )
    if maui_non_null_pr > 0:
        failures.append(f"Maui 2105 contract violated: {maui_non_null_pr} rows have non-NULL performance_ratio.")

    view_counts: Dict[str, int] = {}
    for view_name in views_to_validate:
        safe_view = validate_sql_identifier(view_name, label="view_name")
        vcnt = _query_int(f"SELECT COUNT(*) FROM {safe_schema}.{safe_view};")
        view_counts[safe_view] = vcnt

    if failures:
        raise RedshiftValidationError("Redshift serving validation failed: " + " | ".join(failures))

    return {
        "validated": True,
        "table_counts": observed_counts,
        "duplicate_counts": duplicate_counts,
        "maui_2105_non_null_pr": maui_non_null_pr,
        "view_counts": view_counts,
    }


def load_and_validate_published_tables(
    client: Any,
    table_names: Iterable[str],
    bucket: str,
    run_id: str,
    database: str,
    workgroup_name: str,
    schema: str = "solar_analytics",
    secret_arn: Optional[str] = None,
    iam_role_clause: str = "default",
    published_row_counts: Optional[Dict[str, int]] = None,
    use_manifest: bool = True,
    max_polls: int = 120,
    poll_interval_seconds: float = 2.0,
    timeout_seconds: float = 300.0,
    sleep_fn: Callable[[float], None] = time.sleep,
    monotonic_fn: Callable[[], float] = time.monotonic,
) -> Dict[str, Any]:
    """Run transactional staging COPY/swap for each published table, then verify serving invariants."""
    loaded_tables: List[Dict[str, Any]] = []
    counts_map = published_row_counts or {}

    for tbl in table_names:
        if tbl in counts_map and counts_map[tbl] == 0:
            logger.info(f"Skipping Redshift COPY for {tbl} (0 exported rows in run_{run_id}).")
            continue
        sql = build_staging_load_sql(
            table_name=tbl,
            bucket=bucket,
            run_id=run_id,
            schema=schema,
            iam_role_clause=iam_role_clause,
            use_manifest=use_manifest,
        )
        res = execute_statement_bounded(
            client=client,
            sql=sql,
            database=database,
            workgroup_name=workgroup_name,
            secret_arn=secret_arn,
            max_polls=max_polls,
            poll_interval_seconds=poll_interval_seconds,
            timeout_seconds=timeout_seconds,
            sleep_fn=sleep_fn,
            monotonic_fn=monotonic_fn,
        )
        loaded_tables.append({
            "table_name": tbl,
            "statement_id": res["statement_id"],
            "status": res["status"],
        })

    expected_mins = {
        tbl: 1
        for tbl in (t["table_name"] for t in loaded_tables)
        if counts_map.get(tbl, 1) > 0
    }
    validation = validate_redshift_serving_state(
        client=client,
        database=database,
        workgroup_name=workgroup_name,
        schema=schema,
        secret_arn=secret_arn,
        expected_min_counts=expected_mins if expected_mins else None,
        max_polls=max_polls,
        poll_interval_seconds=poll_interval_seconds,
        timeout_seconds=timeout_seconds,
        sleep_fn=sleep_fn,
        monotonic_fn=monotonic_fn,
    )
    return {
        "loaded_tables": loaded_tables,
        "validation": validation,
    }
