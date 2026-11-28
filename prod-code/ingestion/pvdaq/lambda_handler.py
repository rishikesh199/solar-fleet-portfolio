"""Lambda handler for NREL OpenEDI PVDAQ solar telemetry ingestion.

Implements deterministic partition inventory and update detection against the
official public OEDI data lake (s3://oedi-data-lake/pvdaq/), tracking
partition-level lifecycle states (discovered, changed, processing, committed, failed)
and guaranteeing checkpoints are never advanced on failure.
"""
import json
import logging
import os
import uuid
from datetime import datetime, timezone
from typing import Dict, Any, List

import boto3
from glue.utils.control_table import IngestionControl
from glue.utils.locations import FLEET_SITE_REGISTRY
from ingestion.pvdaq.pvdaq_client import OEDIPVDAQClient

logger = logging.getLogger(__name__)
logger.setLevel(logging.INFO)

DEFAULT_SYSTEM_IDS = list(FLEET_SITE_REGISTRY.keys())


def handler(event: Dict[str, Any], context: Any) -> Dict[str, Any]:
    """
    AWS Lambda entrypoint for NREL OEDI PVDAQ solar telemetry ingestion.
    """
    run_id = event.get("run_id", str(uuid.uuid4()))
    logger.info(f"Starting OEDI PVDAQ ingestion lambda. Run ID: {run_id}")

    control_table_name = os.environ.get("CONTROL_TABLE_NAME", "solar-fleet-ingestion-control-dev")
    bucket_name = os.environ.get("DATA_LAKE_BUCKET", "solar-fleet-data-dev")
    oedi_bucket = os.environ.get("OEDI_BUCKET", "oedi-data-lake")

    s3_client = boto3.client("s3")
    control = IngestionControl(control_table_name)
    client = OEDIPVDAQClient(bucket_name=oedi_bucket, s3_client=s3_client)

    now = datetime.now(timezone.utc)
    uploaded_keys: List[str] = []
    committed_count = 0
    failed_count = 0
    discovered_count = 0
    try:
        control.record_run_start(run_id=run_id, source_name="pvdaq", dataset_name="pv_performance")

        # 1. Ingest & sync metric definitions and site metadata
        if event.get("sync_metadata", True):
            try:
                metrics_def = client.get_metric_definitions()
                metrics_key = f"raw/pvdaq/metadata/metric_definitions_{now.strftime('%Y%m%d')}.json"
                s3_client.put_object(
                    Bucket=bucket_name,
                    Key=metrics_key,
                    Body=json.dumps(metrics_def, indent=2).encode("utf-8"),
                    ContentType="application/json",
                    Metadata={"ingestion_run_id": run_id, "type": "metric_definitions"}
                )
                uploaded_keys.append(metrics_key)

                systems_meta = client.get_systems_metadata()
                meta_key = f"raw/pvdaq/metadata/systems_{now.strftime('%Y%m%d')}.json"
                s3_client.put_object(
                    Bucket=bucket_name,
                    Key=meta_key,
                    Body=json.dumps(systems_meta, indent=2).encode("utf-8"),
                    ContentType="application/json",
                    Metadata={"ingestion_run_id": run_id, "type": "systems_metadata"}
                )
                uploaded_keys.append(meta_key)
            except Exception as meta_err:
                logger.warning(f"Metadata sync encountered non-fatal warning: {meta_err}")

        # 2. Inventory and partition update detection
        systems = event.get("systems", DEFAULT_SYSTEM_IDS)

        for system_id in systems:
            sys_str = str(system_id)
            partitions = client.get_system_partitions(sys_str)
            discovered_count += len(partitions)

            for part in partitions:
                part_key = part["partition_key"]
                etag = part["etag"]
                size_bytes = part["size_bytes"]
                last_modified = part["last_modified"]

                control.record_partition_discovered(
                    source_name="pvdaq",
                    dataset_name="pv_performance",
                    partition_key=part_key,
                    etag=etag,
                    size_bytes=size_bytes,
                    last_modified=last_modified
                )

                # Check if changed or new
                if control.is_partition_changed(
                    source_name="pvdaq",
                    dataset_name="pv_performance",
                    partition_key=part_key,
                    etag=etag,
                    size_bytes=size_bytes
                ):
                    control.record_partition_processing(
                        source_name="pvdaq",
                        dataset_name="pv_performance",
                        partition_key=part_key,
                        run_id=run_id
                    )

                    target_raw_key = f"raw/pvdaq/system_id={sys_str}/{part_key.split('/')[-1]}"

                    try:
                        # Copy partition object into destination data lake raw prefix
                        copy_source = {"Bucket": oedi_bucket, "Key": part_key}
                        s3_client.copy_object(
                            CopySource=copy_source,
                            Bucket=bucket_name,
                            Key=target_raw_key,
                            Metadata={"ingestion_run_id": run_id, "source_etag": etag},
                            MetadataDirective="REPLACE"
                        )

                        # Commit partition checkpoint upon successful transfer
                        control.commit_partition(
                            source_name="pvdaq",
                            dataset_name="pv_performance",
                            partition_key=part_key,
                            run_id=run_id,
                            records_count=1,
                            etag=etag,
                            size_bytes=size_bytes
                        )
                        committed_count += 1
                        uploaded_keys.append(target_raw_key)

                    except Exception as part_err:
                        failed_count += 1
                        logger.error(f"Partition transfer failed for {part_key}: {part_err}")
                        control.fail_partition(
                            source_name="pvdaq",
                            dataset_name="pv_performance",
                            partition_key=part_key,
                            run_id=run_id,
                            error_message=str(part_err)
                        )
                        if event.get("strict_mode", False):
                            raise

        # 3. Update overall watermark only if all processed partitions succeeded
        if failed_count == 0 and committed_count > 0:
            control.update_watermark(
                source_name="pvdaq",
                dataset_name="pv_performance",
                watermark_date=now.strftime("%Y-%m-%d"),
                status="COMMITTED",
                records=committed_count,
                run_id=run_id
            )
        elif committed_count == 0 and failed_count == 0:
            logger.info("No partition changes detected; current checkpoints remain intact.")

        return {
            "statusCode": 200,
            "status": "SUCCESS" if failed_count == 0 else "PARTIAL_FAILURE",
            "run_id": run_id,
            "partitions_discovered": discovered_count,
            "partitions_committed": committed_count,
            "partitions_failed": failed_count,
            "uploaded_files": uploaded_keys,
        }

    except Exception as e:
        logger.error(f"PVDAQ Ingestion Lambda failed: {e}")
        try:
            control.record_run_end(
                source_name="pvdaq",
                dataset_name="pv_performance",
                status="FAILED"
            )
        except Exception:
            pass
        raise
