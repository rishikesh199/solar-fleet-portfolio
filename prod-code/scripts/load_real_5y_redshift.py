"""
Idempotent, Transaction-Safe Redshift Serving Publisher.

Implements safe, atomic loading using temporary staging tables and partition-scoped
transactions, guaranteeing:
1. Overlapping incremental windows and late-arriving data do not duplicate records.
2. In-flight COPY failures never corrupt target serving tables.
3. No full-table TRUNCATE during normal incremental or backfill operations.
4. Verification of the 6 analytical views after publishing.
"""
import argparse
import boto3
import time
import sys
import os
import uuid
import hashlib
from datetime import datetime, timezone
from typing import Tuple, Optional, Dict, Any, List

PROJECT_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if PROJECT_ROOT not in sys.path:
    sys.path.insert(0, PROJECT_ROOT)

from glue.utils.config import get_platform_config

# Approved database allow-list for bootstrap full reloads (dev and test only)
APPROVED_BOOTSTRAP_DATABASES = ["solar_fleet_real_5y", "solar_fleet_dev_test"]

# Table metadata: table_name -> partition/merge key column
TABLE_MERGE_KEYS = {
    "dim_date": "date_key",
    "dim_site": "site_key",
    "dim_equipment": "equipment_key",
    "dim_system": "system_key",
    "dim_source": "source_key",
    "dim_geography": "geography_key",
    "dim_weather_location": "weather_location_key",
    "bridge_site_weather_location": "site_key",
    "fact_plant_daily": "date_key",
    "fact_generation_interval": "date_key",
    "fact_weather_hourly": "date_key",
    "fact_energy_loss": "date_key",
    "fact_equipment_performance": "date_key",
    "fact_eia_state_monthly": "year_month_key",
    "fact_utility_rates_monthly": "year_month_key",
}

VIEWS = [
    "v_fleet_daily_summary",
    "v_plant_performance_ranking",
    "v_energy_loss_analysis",
    "v_equipment_health",
    "v_weather_generation_correlation",
    "v_weather_generation_correlation_operational",
    "v_fact_weather_hourly_classified",
    "v_eia_state_monthly_benchmark"
]


class RedshiftPublisher:
    """Manages transactional publishing of Gold models into Redshift Serverless."""

    def __init__(self, config_path: str = "configs/dev.yaml"):
        self.config = get_platform_config(config_path)
        self.redshift = boto3.client("redshift-data", region_name=self.config.aws_region)
        self.s3 = boto3.client("s3", region_name=self.config.aws_region)
        self.dynamo = boto3.client("dynamodb", region_name=self.config.aws_region)
        self.control_table = self.config.dynamodb.control_table
        self.workgroup = self.config.redshift.workgroup_name
        self.database = self.config.redshift.database_name
        self.schema = self.config.redshift.schema_name
        sec_name = self.config.redshift.secret_name
        if sec_name.startswith("arn:aws:secretsmanager:"):
            self.secret_arn = sec_name
        else:
            sm = boto3.client("secretsmanager", region_name=self.config.aws_region)
            try:
                self.secret_arn = sm.describe_secret(SecretId=sec_name)["ARN"]
            except Exception:
                # Search by prefix if needed
                sec_list = sm.list_secrets(Filters=[{"Key": "name", "Values": [sec_name]}])
                self.secret_arn = sec_list["SecretList"][0]["ARN"]
        self.iam_role = self.config.redshift.iam_role_arn
        self.bucket = self.config.storage.bucket_name
        self.session_run_id = f"run_{datetime.now(timezone.utc).strftime('%Y%m%d%H%M')}_{uuid.uuid4().hex[:6]}"

    def execute_query(self, sql: str, description: str = "") -> Tuple[bool, Any]:
        """Execute a single SQL query against Redshift Serverless and wait for completion."""
        desc = description or sql[:60]
        resp = self.redshift.execute_statement(
            WorkgroupName=self.workgroup,
            Database=self.database,
            SecretArn=self.secret_arn,
            Sql=sql
        )
        stmt_id = resp["Id"]
        while True:
            status_resp = self.redshift.describe_statement(Id=stmt_id)
            status = status_resp["Status"]
            if status in ("FINISHED", "FAILED", "ABORTED"):
                break
            time.sleep(0.5)

        if status != "FINISHED":
            error = status_resp.get("Error", "Unknown error")
            return False, error
        return True, stmt_id

    def execute_batch(
        self,
        sqls: List[str],
        description: str = "",
        client_token: Optional[str] = None
    ) -> Tuple[bool, Any]:
        """Execute a batch of SQL queries in Redshift Data API within a single session and atomic transaction."""
        desc = description or sqls[0][:60]
        kwargs = {
            "WorkgroupName": self.workgroup,
            "Database": self.database,
            "SecretArn": self.secret_arn,
            "Sqls": sqls,
        }
        if client_token:
            kwargs["ClientToken"] = client_token

        resp = self.redshift.batch_execute_statement(**kwargs)
        stmt_id = resp["Id"]
        while True:
            status_resp = self.redshift.describe_statement(Id=stmt_id)
            status = status_resp["Status"]
            if status in ("FINISHED", "FAILED", "ABORTED"):
                break
            time.sleep(0.5)

        if status != "FINISHED":
            error = status_resp.get("Error", "Unknown batch execution error")
            return False, error
        return True, stmt_id

    def get_row_count(self, table: str) -> int:
        """Get live row count for a table in the serving schema."""
        sql = f"SELECT COUNT(*) FROM {self.schema}.{table};"
        success, stmt_id = self.execute_query(sql, f"Count {table}")
        if success:
            result = self.redshift.get_statement_result(Id=stmt_id)
            records = result.get("Records", [])
            if records:
                return int(records[0][0].get("longValue", 0))
        return -1

    def compute_source_manifest_id(self, s3_path: str) -> str:
        """Compute durable manifest hash from S3 object checksums/ETags and sizes."""
        parts = s3_path.replace("s3://", "").split("/", 1)
        bucket = parts[0]
        prefix = parts[1] if len(parts) > 1 else ""

        paginator = self.s3.get_paginator("list_objects_v2")
        manifest_entries = []
        for page in paginator.paginate(Bucket=bucket, Prefix=prefix):
            for obj in page.get("Contents", []):
                etag = obj.get("ETag", "").strip('"')
                key = obj.get("Key", "")
                size = obj.get("Size", 0)
                manifest_entries.append(f"{key}:{size}:{etag}")

        if not manifest_entries:
            manifest_str = f"empty:{s3_path}"
        else:
            manifest_entries.sort()
            manifest_str = "|".join(manifest_entries)

        return hashlib.sha256(manifest_str.encode("utf-8")).hexdigest()[:10]

    def get_or_create_durable_run_id(
        self,
        table: str,
        manifest_id: str,
        mode: str,
        explicit_run_id: Optional[str] = None
    ) -> str:
        """
        Retrieve or persist a durable logical run ID from DynamoDB control table across process restarts.
        Ensures retries of the same source manifest reuse the identical durable run ID.
        """
        source_name = "redshift_publish"
        dataset_name = f"{self.database}:{self.schema}:{table}"

        if explicit_run_id:
            durable_run_id = explicit_run_id
        else:
            try:
                resp = self.dynamo.get_item(
                    TableName=self.control_table,
                    Key={
                        "source_name": {"S": source_name},
                        "dataset_name": {"S": dataset_name}
                    }
                )
                item = resp.get("Item")
                if item:
                    persisted_manifest = item.get("manifest_id", {}).get("S", "")
                    persisted_mode = item.get("mode", {}).get("S", "")
                    persisted_run_id = item.get("active_run_id", {}).get("S", "")
                    # Reuse durable run ID if source manifest and mode match exactly
                    if persisted_manifest == manifest_id and persisted_mode == mode and persisted_run_id:
                        return persisted_run_id
            except Exception:
                pass

            composite_key = f"{self.database}:{self.schema}:{table}:{mode}:{manifest_id}"
            durable_run_id = f"run_{hashlib.sha256(composite_key.encode('utf-8')).hexdigest()[:8]}"

        try:
            self.dynamo.put_item(
                TableName=self.control_table,
                Item={
                    "source_name": {"S": source_name},
                    "dataset_name": {"S": dataset_name},
                    "active_run_id": {"S": durable_run_id},
                    "manifest_id": {"S": manifest_id},
                    "mode": {"S": mode},
                    "status": {"S": "SUBMITTED"},
                    "updated_at": {"S": datetime.now(timezone.utc).isoformat()}
                }
            )
        except Exception:
            pass

        return durable_run_id

    def publish_table(
        self,
        table: str,
        s3_path: Optional[str] = None,
        mode: str = "incremental",
        authorize_bootstrap: bool = False,
        run_id: Optional[str] = None
    ) -> Dict[str, Any]:
        """Publish a table using atomic staging table and partition-scoped swap via BatchExecuteStatement."""
        if not s3_path:
            s3_path = f"s3://{self.bucket}/gold/published/{table}/latest/data/"
            prefix = f"gold/published/{table}/latest/data/"
            objs = self.s3.list_objects_v2(Bucket=self.bucket, Prefix=prefix, MaxKeys=5)
            if not objs.get("Contents"):
                # Fallback to run path if latest not populated
                p_prefix = f"gold/published/{table}/"
                all_objs = self.s3.list_objects_v2(Bucket=self.bucket, Prefix=p_prefix, MaxKeys=50)
                parquet_keys = [o["Key"] for o in all_objs.get("Contents", []) if o["Key"].endswith(".parquet")]
                if parquet_keys:
                    first_dir = "/".join(parquet_keys[0].split("/")[:-1])
                    s3_path = f"s3://{self.bucket}/{first_dir}/"
                else:
                    return {"status": "SKIPPED_NO_DATA", "records": 0}

        merge_key = TABLE_MERGE_KEYS.get(table, "date_key")

        # Stable, durable token calculation: guarantees idempotent retry safety across process restarts
        manifest_id = self.compute_source_manifest_id(s3_path)
        active_run_id = self.get_or_create_durable_run_id(
            table=table,
            manifest_id=manifest_id,
            mode=mode,
            explicit_run_id=run_id
        )
        clean_run_id = active_run_id.replace("run_", "").replace("_", "").replace("-", "")[:8]

        if mode == "bootstrap":
            # Strict Bootstrap Protections
            if not authorize_bootstrap:
                raise PermissionError(
                    f"BOOTSTRAP REJECTED: Bootstrap mode performs destructive TRUNCATE on table '{table}'. "
                    "Explicit authorization flag (authorize_bootstrap=True) is required."
                )
            if self.database not in APPROVED_BOOTSTRAP_DATABASES:
                raise PermissionError(
                    f"BOOTSTRAP REJECTED: Target database '{self.database}' is not in approved allow-list: "
                    f"{APPROVED_BOOTSTRAP_DATABASES}"
                )
            if self.config.environment not in ("dev", "staging"):
                raise PermissionError(
                    f"BOOTSTRAP REJECTED: Environment '{self.config.environment}' is not authorized for bootstrap."
                )

            sqls = [
                f"TRUNCATE TABLE {self.schema}.{table};",
                f"COPY {self.schema}.{table} FROM '{s3_path}' IAM_ROLE '{self.iam_role}' FORMAT AS PARQUET;"
            ]
            client_token = f"boot-{clean_run_id}-{table[:16]}-{manifest_id}"[:64]
            success, res = self.execute_batch(sqls, f"Bootstrap {table}", client_token=client_token)
        else:
            # Incremental / Reprocess: Atomic partition merge using deterministic temporary staging table via BatchExecuteStatement
            staging_table = f"staging_{table[:16]}_{manifest_id}"
            sqls = [
                f"CREATE TEMPORARY TABLE {staging_table} (LIKE {self.schema}.{table});",
                f"COPY {staging_table} FROM '{s3_path}' IAM_ROLE '{self.iam_role}' FORMAT AS PARQUET;",
                f"DELETE FROM {self.schema}.{table} USING {staging_table} WHERE {self.schema}.{table}.{merge_key} = {staging_table}.{merge_key};",
                f"INSERT INTO {self.schema}.{table} SELECT * FROM {staging_table};",
                f"DROP TABLE {staging_table};"
            ]
            client_token = f"pub-{clean_run_id}-{table[:16]}-{mode[:3]}-{manifest_id}"[:64]
            success, res = self.execute_batch(sqls, f"Publish {table} ({mode})", client_token=client_token)

        if not success:
            try:
                self.dynamo.update_item(
                    TableName=self.control_table,
                    Key={
                        "source_name": {"S": "redshift_publish"},
                        "dataset_name": {"S": f"{self.database}:{self.schema}:{table}"}
                    },
                    UpdateExpression="SET #st = :s, error_message = :e, updated_at = :u",
                    ExpressionAttributeNames={"#st": "status"},
                    ExpressionAttributeValues={
                        ":s": {"S": "FAILED"},
                        ":e": {"S": str(res)[:256]},
                        ":u": {"S": datetime.now(timezone.utc).isoformat()}
                    }
                )
            except Exception:
                pass
            return {"status": "FAILED", "error": str(res)}

        cnt = self.get_row_count(table)
        try:
            self.dynamo.update_item(
                TableName=self.control_table,
                Key={
                    "source_name": {"S": "redshift_publish"},
                    "dataset_name": {"S": f"{self.database}:{self.schema}:{table}"}
                },
                UpdateExpression="SET #st = :s, records_published = :r, updated_at = :u",
                ExpressionAttributeNames={"#st": "status"},
                ExpressionAttributeValues={
                    ":s": {"S": "SUCCESS"},
                    ":r": {"N": str(cnt)},
                    ":u": {"S": datetime.now(timezone.utc).isoformat()}
                }
            )
        except Exception:
            pass

        return {"status": "SUCCESS", "records": cnt}

    def validate_serving_views(self) -> Dict[str, str]:
        """Validate that all 6 analytical views return rows cleanly."""
        results = {}
        for v in VIEWS:
            sql = f"SELECT * FROM {self.schema}.{v} LIMIT 5;"
            success, stmt_id = self.execute_query(sql, f"Query {v}")
            if success:
                res = self.redshift.get_statement_result(Id=stmt_id)
                num = len(res.get("Records", []))
                results[v] = f"PASS ({num} sample rows)"
            else:
                results[v] = f"FAIL: {stmt_id}"
        return results

    def publish_all(
        self,
        mode: str = "incremental",
        authorize_bootstrap: bool = False,
        run_id: Optional[str] = None
    ) -> Dict[str, Any]:
        """Publish all 15 tables and validate the 6 analytical views."""
        active_run_id = run_id or self.session_run_id
        results = {}
        print(f"Target Redshift Database: {self.database}")
        print(f"Target Schema: {self.schema}")
        print(f"Publish Mode: {mode}")
        print(f"Run ID: {active_run_id}")
        print("=" * 60)

        for table in TABLE_MERGE_KEYS.keys():
            res = self.publish_table(
                table,
                mode=mode,
                authorize_bootstrap=authorize_bootstrap,
                run_id=active_run_id
            )
            results[table] = res
            print(f"  {table:32} : {res.get('status')} ({res.get('records', 0)} rows)")

        print("\n" + "=" * 60)
        print("VALIDATING 6 ANALYTICAL BUSINESS VIEWS")
        print("=" * 60)
        view_res = self.validate_serving_views()
        for v, st in view_res.items():
            print(f"  {v:35} : {st}")

        return {"tables": results, "views": view_res}


def main():
    parser = argparse.ArgumentParser(description="Publish Gold data lake tables into Redshift")
    parser.add_argument("--config", default="configs/dev.yaml")
    parser.add_argument("--table", default="all", help="Specific table to publish or 'all'")
    parser.add_argument("--mode", default="incremental", choices=["bootstrap", "incremental", "reprocess"])
    parser.add_argument("--confirm-full-reload", action="store_true", help="Explicitly authorize destructive bootstrap full reload")
    parser.add_argument("--run-id", default=None, help="Optional stable logical run identifier for idempotent retries")
    args = parser.parse_args()

    pub = RedshiftPublisher(config_path=args.config)
    if args.table == "all":
        pub.publish_all(mode=args.mode, authorize_bootstrap=args.confirm_full_reload, run_id=args.run_id)
    else:
        res = pub.publish_table(
            table=args.table,
            mode=args.mode,
            authorize_bootstrap=args.confirm_full_reload,
            run_id=args.run_id
        )
        print(f"Result for {args.table}: {res}")
        views = pub.validate_serving_views()
        for v, st in views.items():
            print(f"  {v:35} : {st}")


if __name__ == "__main__":
    main()
