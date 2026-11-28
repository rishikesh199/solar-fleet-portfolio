#!/usr/bin/env python3
"""Administrative tool to inspect, heal, and reconcile DynamoDB ingestion control table records.

Usage:
    # Inspect all registered sources
    python scripts/reconcile_control_table.py --environment prod --action inspect

    # Recover any stale RUNNING items (older than 2h)
    python scripts/reconcile_control_table.py --environment prod --action heal-stale

    # Reset specific stuck item to COMPLETED while preserving watermark
    python scripts/reconcile_control_table.py --environment prod --action reset --source pvdaq --dataset pv_performance --target_status COMPLETED
"""
import argparse
import logging
import os
import sys
from typing import Dict, Any

# Ensure project root is in sys.path
sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), "..")))

from glue.utils.control_table import IngestionControl

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
logger = logging.getLogger("reconcile_control_table")


def main():
    parser = argparse.ArgumentParser(description="Reconcile and heal DynamoDB ingestion control table items.")
    parser.add_argument("--environment", default="prod", choices=["dev", "prod"], help="Environment name")
    parser.add_argument("--table_name", default=None, help="Explicit DynamoDB table name")
    parser.add_argument("--action", required=True, choices=["inspect", "heal-stale", "reset"], help="Action to execute")
    parser.add_argument("--source", default="pvdaq", help="Source name for reset")
    parser.add_argument("--dataset", default="pv_performance", help="Dataset name for reset")
    parser.add_argument("--target_status", default="COMPLETED", help="Target status for reset")

    args = parser.parse_args()
    table_name = args.table_name or f"solar-fleet-ingestion-control-{args.environment}"
    logger.info(f"Connecting to DynamoDB control table: {table_name}")

    control = IngestionControl(table_name=table_name)

    if args.action == "inspect":
        checkpoint = control.get_checkpoint(args.source, args.dataset)
        logger.info(f"Checkpoint for {args.source}/{args.dataset}:")
        for k, v in sorted(checkpoint.items()):
            logger.info(f"  {k}: {v}")
        if control.is_run_stale(checkpoint):
            logger.warning(f"Item is currently in STALE RUNNING state!")

    elif args.action == "heal-stale":
        recovered = control.recover_stale_run_if_needed(args.source, args.dataset)
        if recovered:
            logger.info(f"Successfully auto-recovered stale lease for {args.source}/{args.dataset}.")
        else:
            logger.info(f"No stale lease detected for {args.source}/{args.dataset}.")

    elif args.action == "reset":
        result = control.reset_checkpoint_status(
            source_name=args.source,
            dataset_name=args.dataset,
            target_status=args.target_status,
            reset_attempt_count=True,
        )
        logger.info(f"Reset complete. Updated attributes: {result}")


if __name__ == "__main__":
    main()
