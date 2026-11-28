"""Unified Ingestion & Transformation Execution Framework.

Provides a unified interface across all data sources, processing layers, and execution modes:
- bootstrap: One-time initial historical load for a specified date range.
- incremental: Process only new or changed source records since last committed checkpoint.
- backfill: Process an explicitly specified historical date range without resetting unrelated checkpoints.
- reprocess: Recalculate selected affected partitions after transformation or source corrections.
- dry-run: Preview planned date ranges, partitions, and target operations with zero writes or state mutations.

Supports both command-line execution and AWS Glue / Step Functions parameter passing.
"""
import argparse
import json
import logging
import os
import sys
import uuid
from datetime import datetime, timezone
from typing import Dict, Any, Optional, List, Tuple

import boto3

# Add project root to path
PROJECT_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if PROJECT_ROOT not in sys.path:
    sys.path.insert(0, PROJECT_ROOT)

from glue.utils.config import get_platform_config, PlatformConfig
from glue.utils.control_table import IngestionControl

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s: %(message)s"
)
logger = logging.getLogger("unified_pipeline")


APPROVED_TARGET_DATABASES = ["solar_fleet_real_5y", "solar_fleet_dev_test", "solar_fleet_prod"]


class PipelineExecutionRunner:
    """Orchestrates source ingestion, medallion processing, and checkpoint progression."""

    def __init__(
        self,
        config: PlatformConfig,
        mode: str = "incremental",
        dry_run: bool = False,
        authorize_bootstrap: bool = False
    ):
        self.config = config
        self.mode = mode
        self.dry_run = dry_run or (mode == "dry-run")
        self.authorize_bootstrap = authorize_bootstrap

        # Strict Bootstrap Safeguards
        if self.mode == "bootstrap" and not self.dry_run:
            if not self.authorize_bootstrap:
                raise PermissionError(
                    "BOOTSTRAP REJECTED: Bootstrap is a full-reload operation and not a normal incremental run. "
                    "Explicit authorization is required via --authorize-bootstrap."
                )
            if self.config.redshift.database_name not in APPROVED_TARGET_DATABASES:
                raise PermissionError(
                    f"BOOTSTRAP REJECTED: Target database '{self.config.redshift.database_name}' is not in approved "
                    f"allow-list: {APPROVED_TARGET_DATABASES}."
                )
            if self.config.environment not in ("dev", "staging", "prod"):
                raise PermissionError(
                    f"BOOTSTRAP REJECTED: Environment '{self.config.environment}' is not authorized for bootstrap."
                )
            if self.config.environment == "prod" and self.config.redshift.database_name == "solar_fleet_real_5y":
                raise PermissionError(
                    "CRITICAL SAFETY VIOLATION: Production bootstrap cannot target DEV database 'solar_fleet_real_5y'."
                )
            logger.warning("BOOTSTRAP AUTHORIZATION VERIFIED: Full-reload execution permitted.")

        self.control = IngestionControl(
            table_name=config.dynamodb.control_table,
            region_name=config.aws_region
        )
        self.lambda_client = boto3.client("lambda", region_name=config.aws_region)
        self.glue_client = boto3.client("glue", region_name=config.aws_region)
        self.s3_client = boto3.client("s3", region_name=config.aws_region)
        self.redshift_client = boto3.client("redshift-data", region_name=config.aws_region)

    def plan_execution(
        self,
        source: str,
        start_date: Optional[str] = None,
        end_date: Optional[str] = None
    ) -> Dict[str, Any]:
        """Plan the execution window, target partitions, and operations."""
        source_cfg = self.config.sources.get(source)
        if not source_cfg:
            raise ValueError(f"Unknown source: '{source}'. Configured: {list(self.config.sources.keys())}")

        dataset_name = source_cfg.dataset_name
        checkpoint = self.control.get_checkpoint(source, dataset_name)
        current_watermark = checkpoint.get("watermark_date", "1970-01-01T00:00:00Z")

        # Determine target window
        if self.mode == "bootstrap":
            w_start = start_date or source_cfg.default_date_range.get("start", "2019-01-01")
            w_end = end_date or source_cfg.default_date_range.get("end", "2023-12-31")
        elif self.mode in ("backfill", "reprocess"):
            if not start_date or not end_date:
                raise ValueError(f"Mode '{self.mode}' requires explicit --start-date and --end-date.")
            w_start = start_date
            w_end = end_date
        else: # incremental or dry-run
            dt_start, dt_end = self.control.calculate_next_window(
                source_name=source,
                dataset_name=dataset_name,
                mode=self.mode,
                explicit_start=start_date,
                explicit_end=end_date
            )
            w_start = dt_start.strftime("%Y-%m-%d")
            w_end = dt_end.strftime("%Y-%m-%d")

        plan = {
            "source": source,
            "dataset_name": dataset_name,
            "mode": self.mode,
            "dry_run": self.dry_run,
            "current_watermark": current_watermark,
            "planned_window": {
                "start": w_start,
                "end": w_end
            },
            "lookback_window_days": source_cfg.lookback_window_days,
            "primary_business_keys": source_cfg.primary_business_keys,
            "target_s3_prefix": f"raw/{source}/",
            "will_advance_checkpoint": (self.mode == "incremental" and not self.dry_run)
        }
        return plan

    def execute_source_ingestion(self, plan: Dict[str, Any], run_id: str) -> Dict[str, Any]:
        """Trigger source ingestion via dedicated Lambda or direct API call."""
        source = plan["source"]
        window = plan["planned_window"]
        lambda_func = f"solar-fleet-{source.replace('eia923', 'eia').replace('eia861m', 'eia')}-ingestion-{self.config.environment}"

        logger.info(f"[{source.upper()}] Execution Plan: Mode={plan['mode']} ({window['start']} -> {window['end']})")

        if self.dry_run:
            logger.info(f"[DRY-RUN] Would invoke Lambda {lambda_func} with payload: {window}")
            return {
                "status": "DRY_RUN_SUCCESS",
                "run_id": run_id,
                "records_processed": 0,
                "planned_operations": [
                    f"Invoke Lambda {lambda_func}",
                    f"Write raw objects to s3://{self.config.storage.bucket_name}/raw/{source}/",
                    "Delta MERGE into Bronze layer with partition pruning",
                    "Update Gold facts and transactionally load Redshift staging"
                ]
            }

        # Live AWS Cloud execution via Lambda
        payload = {
            "run_id": run_id,
            "mode": self.mode,
            "start_date": window["start"],
            "end_date": window["end"],
            "environment": self.config.environment,
            "bucket_name": self.config.storage.bucket_name
        }

        logger.info(f"Invoking Lambda {lambda_func} in AWS Cloud...")
        try:
            resp = self.lambda_client.invoke(
                FunctionName=lambda_func,
                InvocationType="RequestResponse",
                Payload=json.dumps(payload).encode("utf-8")
            )
            result_payload = json.loads(resp["Payload"].read().decode("utf-8"))
            status_code = resp.get("StatusCode", 500)
            if status_code != 200 or result_payload.get("status") == "FAILED":
                raise RuntimeError(f"Lambda execution failed: {result_payload}")
            logger.info(f"Lambda {lambda_func} returned successfully: {result_payload.get('status')}")
            return result_payload
        except Exception as e:
            logger.error(f"Failed invoking Lambda {lambda_func}: {e}")
            raise

    def run(
        self,
        source: str = "all",
        layer: str = "all",
        start_date: Optional[str] = None,
        end_date: Optional[str] = None
    ) -> Dict[str, Any]:
        """Execute unified pipeline flow."""
        run_id = str(uuid.uuid4())
        logger.info(f"=== STARTING PIPELINE EXECUTION (Run ID: {run_id}, Mode: {self.mode}, DryRun: {self.dry_run}) ===")

        target_sources = list(self.config.sources.keys()) if source == "all" else [source]
        run_results = {}

        for src in target_sources:
            plan = self.plan_execution(src, start_date=start_date, end_date=end_date)
            logger.info(f"\n--- Planning source: {src} ---")
            logger.info(json.dumps(plan, indent=2))

            lock_scope = f"{src}#{plan['dataset_name']}"
            acquired = False
            token = None

            if not self.dry_run:
                acquired, token = self.control.acquire_lock(
                    lock_scope=lock_scope,
                    owner_id=run_id,
                    execution_id=run_id,
                    lease_duration_seconds=600
                )
                if not acquired:
                    logger.error(f"SKIPPING {src}: Could not acquire distributed lock for '{lock_scope}'. Another pipeline run is active.")
                    run_results[src] = {
                        "plan": plan,
                        "status": "BLOCKED_LOCK_ACQUISITION",
                        "error": f"Concurrent lock held on {lock_scope}"
                    }
                    continue

                self.control.record_run_start(
                    run_id=run_id,
                    source_name=src,
                    dataset_name=plan["dataset_name"],
                    mode=self.mode,
                    requested_date_range=plan["planned_window"],
                    pipeline_version=self.config.pipeline.version
                )

            try:
                ingest_res = self.execute_source_ingestion(plan, run_id=run_id)
                run_results[src] = {
                    "plan": plan,
                    "ingestion_result": ingest_res,
                    "status": "SUCCESS"
                }

                if not self.dry_run and plan["will_advance_checkpoint"]:
                    records = ingest_res.get("records_processed", 0)
                    self.control.commit_checkpoint(
                        run_id=run_id,
                        source_name=src,
                        dataset_name=plan["dataset_name"],
                        watermark_date=plan["planned_window"]["end"],
                        records_processed=records,
                        mode=self.mode,
                        pipeline_version=self.config.pipeline.version,
                        environment=self.config.environment
                    )
            except Exception as err:
                run_results[src] = {
                    "plan": plan,
                    "status": "FAILED",
                    "error": str(err)
                }
                if not self.dry_run:
                    self.control.record_run_failure(
                        run_id=run_id,
                        source_name=src,
                        dataset_name=plan["dataset_name"],
                        error_message=str(err)
                    )
                logger.error(f"Source {src} execution failed: {err}")
            finally:
                if acquired and token:
                    self.control.release_lock(lock_scope=lock_scope, owner_id=run_id, fencing_token=token)

        logger.info(f"=== PIPELINE EXECUTION COMPLETED (Run ID: {run_id}) ===")
        return run_results


def parse_args(args=None):
    parser = argparse.ArgumentParser(description="Enterprise Solar Fleet Unified Ingestion Pipeline")
    parser.add_argument("--environment", default="dev", help="Target environment (dev, prod)")
    parser.add_argument("--config", default="configs/dev.yaml", help="Path to platform config YAML")
    parser.add_argument("--source", default="all", choices=["all", "pvdaq", "nsrdb", "nasa_power", "eia923", "eia861m"], help="Data source to process")
    parser.add_argument("--mode", default="incremental", choices=["bootstrap", "incremental", "backfill", "reprocess", "dry-run"], help="Execution mode")
    parser.add_argument("--layer", default="all", choices=["all", "ingestion", "bronze", "silver", "gold", "redshift"], help="Target pipeline layer")
    parser.add_argument("--start-date", dest="start_date", help="Start date (YYYY-MM-DD or YYYY-MM)")
    parser.add_argument("--end-date", dest="end_date", help="End date (YYYY-MM-DD or YYYY-MM)")
    parser.add_argument("--dry-run", dest="dry_run", action="store_true", help="Run in dry-run preview mode with zero writes")
    parser.add_argument("--authorize-bootstrap", dest="authorize_bootstrap", action="store_true", help="Explicitly authorize destructive bootstrap full reload")
    parser.add_argument("--inspect-locks", dest="inspect_locks", action="store_true", help="Inspect all active distributed locks")
    parser.add_argument("--release-lock", dest="release_lock", help="Force release a specific distributed lock scope (emergency recovery)")
    parser.add_argument("--check-freshness", dest="check_freshness", action="store_true", help="Evaluate SLA freshness across all data sources")
    return parser.parse_args(args)


parse_arguments = parse_args


if __name__ == "__main__":
    args = parse_args()
    cfg = get_platform_config(args.config)
    control = IngestionControl(table_name=cfg.dynamodb.control_table, region_name=cfg.aws_region)

    if args.inspect_locks:
        print("--- ACTIVE DISTRIBUTED LOCKS ---")
        for src in ["pvdaq", "nsrdb", "nasa_power", "eia923", "eia861m", "redshift_publish"]:
            state = control.get_lock_state(f"{src}#default")
            if state:
                print(f"Scope: {state.get('lock_scope')} | Owner: {state.get('owner_id')} | Expires: {state.get('expires_at_iso')}")
        sys.exit(0)

    if args.release_lock:
        print(f"Force-releasing lock: {args.release_lock}")
        control.table.delete_item(Key=control._get_lock_keys(args.release_lock))
        print("Lock released successfully.")
        sys.exit(0)

    if args.check_freshness:
        from glue.utils.freshness import FreshnessMonitor
        monitor = FreshnessMonitor(aws_region=cfg.aws_region, environment=cfg.environment)
        source_datasets = [
            ("pvdaq", "pv_performance"),
            ("nasa_power", "meteorology"),
            ("nsrdb", "solar_weather"),
            ("eia", "electricity_data")
        ]
        print("\n" + "=" * 90)
        print("SOURCE DATA FRESHNESS & SLA STATUS (MEASURED LIVE AGAINST DYNAMODB WATERMARKS)")
        print("=" * 90)
        for s_key, ds_key in source_datasets:
            chk = control.get_checkpoint(s_key, ds_key)
            w_str = chk.get("watermark_date")
            rep = monitor.calculate_freshness(s_key, ds_key, w_str)
            print(f"{s_key.upper():<12} | Watermark: {str(w_str):<22} | Lag: {rep.data_lag_hours:>8.1f}h | SLA Limit: {rep.sla_threshold_hours:>5}h | Status: {rep.status_summary}")
        print("=" * 90)
        sys.exit(0)

    runner = PipelineExecutionRunner(
        config=cfg,
        mode=args.mode,
        dry_run=args.dry_run,
        authorize_bootstrap=args.authorize_bootstrap
    )
    results = runner.run(
        source=args.source,
        layer=args.layer,
        start_date=args.start_date,
        end_date=args.end_date
    )
    print("\n" + "=" * 80)
    print("EXECUTION SUMMARY:")
    print("=" * 80)
    for s, res in results.items():
        print(f"Source: {s:<12} | Status: {res['status']}")
    print("=" * 80)

