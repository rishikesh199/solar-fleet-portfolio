"""Ingestion control table management via DynamoDB.

Tracks high-water marks (watermarks), partition states, and execution modes
(bootstrap, incremental, backfill, reprocess, dry-run) to guarantee that:
1. No data is missed and duplicates are handled via configurable overlap windows.
2. Checkpoints advance ONLY after output publishing and reconciliation succeed.
3. Failed runs are safely and idempotently retryable.
4. Each source and dataset has an independent watermark.
"""
import logging
import os
import time
import uuid
from contextlib import contextmanager
from datetime import datetime, timedelta, timezone
from typing import Tuple, Optional, Dict, Any, List, Generator

import boto3
from botocore.exceptions import ClientError

logger = logging.getLogger(__name__)


class IngestionControlError(Exception):
    """Base exception for IngestionControl errors."""
    pass


class LockAcquisitionError(IngestionControlError):
    """Raised when a distributed lock cannot be acquired or ownership cannot be established."""
    pass


class LockRenewalError(IngestionControlError):
    """Raised when an active distributed lock cannot be renewed."""
    pass


class LockOwnershipError(LockAcquisitionError):
    """Raised when an operation is attempted by a process that does not hold valid lock ownership."""
    pass


class IngestionControl:
    """Manager for ingestion state, source checkpoints, and partition inventory."""

    def __init__(self, table_name: Optional[str] = None, region_name: str = 'us-east-1'):
        if not table_name:
            env = os.environ.get("ENVIRONMENT", "dev")
            table_name = os.environ.get("CONTROL_TABLE_NAME", f"solar-fleet-ingestion-control-{env}")
        self.table_name = table_name
        self.dynamodb = boto3.resource('dynamodb', region_name=region_name)
        self.table = self.dynamodb.Table(table_name)
        self.default_overlap_days = 1

    def get_checkpoint(self, source_name: str, dataset_name: str) -> Dict[str, Any]:
        """
        Retrieve the current checkpoint for a source/dataset combination.
        Returns a dictionary with checkpoint details, or defaults if not found.
        """
        try:
            response = self.table.get_item(
                Key={
                    'source_name': source_name,
                    'dataset_name': dataset_name
                }
            )
            item = response.get('Item', {})
            if not item:
                logger.info(f"No checkpoint found for {source_name}/{dataset_name}. Defaulting to initial state.")
                return {
                    'watermark_date': '1970-01-01T00:00:00Z',
                    'source_high_watermark': '1970-01-01T00:00:00Z',
                    'status': 'INITIAL',
                    'last_run_id': 'NONE',
                    'attempt_count': 0,
                    'reconciliation_status': 'UNCHECKED'
                }
            return item
        except ClientError as e:
            logger.error(f"DynamoDB ClientError fetching checkpoint: {e}")
            raise IngestionControlError(f"Failed to fetch checkpoint: {e}")

    # Backward compatibility alias
    get_watermark = get_checkpoint

    def commit_checkpoint(
        self,
        run_id: str,
        source_name: str,
        dataset_name: str,
        watermark_date: str,
        high_watermark: Optional[str] = None,
        records_processed: int = 0,
        mode: str = "incremental",
        input_manifest: Optional[str] = None,
        output_manifest: Optional[str] = None,
        reconciliation_status: str = "RECONCILED",
        pipeline_version: str = "1.2.0",
        environment: str = "dev"
    ):
        """
        Atomically advance source-specific checkpoint.
        CRITICAL GUARDRAIL: Must only be called after downstream publishing and reconciliation succeed.
        """
        now_iso = datetime.now(timezone.utc).isoformat()
        item = {
            'source_name': source_name,
            'dataset_name': dataset_name,
            'watermark_date': watermark_date,
            'source_high_watermark': high_watermark or watermark_date,
            'status': 'SUCCESS',
            'records_processed': records_processed,
            'last_run_id': run_id,
            'last_run_mode': mode,
            'input_manifest_ref': input_manifest or "none",
            'output_manifest_ref': output_manifest or "none",
            'reconciliation_status': reconciliation_status,
            'pipeline_version': pipeline_version,
            'environment': environment,
            'last_updated': now_iso,
            'end_time': now_iso
        }
        try:
            self.table.put_item(Item=item)
            logger.info(f"Committed checkpoint for {source_name}/{dataset_name} to {watermark_date} (mode={mode}, run_id={run_id})")
        except ClientError as e:
            logger.error(f"DynamoDB ClientError committing checkpoint: {e}")
            raise IngestionControlError(f"Failed to commit checkpoint: {e}")

    # Backward compatibility alias
    def update_watermark(
        self,
        source_name: str,
        dataset_name: str,
        watermark_date: str,
        status: str,
        records: int,
        run_id: str
    ):
        """Legacy watermark update method, mapped to commit_checkpoint."""
        self.commit_checkpoint(
            run_id=run_id,
            source_name=source_name,
            dataset_name=dataset_name,
            watermark_date=watermark_date,
            records_processed=records
        )

    MAX_LEASE_SECONDS = 7200

    def is_run_stale(self, item: Dict[str, Any], max_lease_seconds: int = MAX_LEASE_SECONDS) -> bool:
        """Check if an item in RUNNING status has exceeded the lease duration."""
        if not item or item.get("status") != "RUNNING":
            return False
        start_time_str = item.get("start_time")
        if not start_time_str:
            return True
        try:
            start_dt = datetime.fromisoformat(str(start_time_str).replace("Z", "+00:00"))
            age = (datetime.now(timezone.utc) - start_dt).total_seconds()
            return age > max_lease_seconds
        except Exception:
            return True

    def recover_stale_run_if_needed(self, source_name: str, dataset_name: str, max_lease_seconds: int = MAX_LEASE_SECONDS) -> bool:
        """Detect and self-heal orphaned RUNNING state if older than lease threshold."""
        try:
            item = self.get_checkpoint(source_name, dataset_name)
            if self.is_run_stale(item, max_lease_seconds):
                logger.warning(
                    f"Detected stale RUNNING state for {source_name}/{dataset_name} "
                    f"(start_time={item.get('start_time')}, attempt_count={item.get('attempt_count')}). "
                    "Auto-recovering lease: transitioning to FAILED_TIMEOUT."
                )
                self.record_run_failure(
                    run_id=item.get("last_run_id", "stale_run"),
                    source_name=source_name,
                    dataset_name=dataset_name,
                    error_message=f"Auto lease recovery: run timed out after {max_lease_seconds}s"
                )
                return True
        except Exception as e:
            logger.warning(f"Error checking stale run for {source_name}/{dataset_name}: {e}")
        return False

    def reset_checkpoint_status(
        self,
        source_name: str,
        dataset_name: str,
        target_status: str = "COMPLETED",
        reset_attempt_count: bool = True
    ) -> Dict[str, Any]:
        """Safely reset status of a stuck control table item while preserving watermark and audit fields."""
        now_iso = datetime.now(timezone.utc).isoformat()
        expr = "SET #s = :status, last_updated = :time"
        vals: Dict[str, Any] = {':status': target_status, ':time': now_iso}
        if reset_attempt_count:
            expr += ", attempt_count = :zero"
            vals[':zero'] = 0
        try:
            resp = self.table.update_item(
                Key={'source_name': source_name, 'dataset_name': dataset_name},
                UpdateExpression=expr,
                ExpressionAttributeNames={'#s': 'status'},
                ExpressionAttributeValues=vals,
                ReturnValues="ALL_NEW"
            )
            logger.info(f"Successfully reset {source_name}/{dataset_name} status to {target_status}.")
            return resp.get("Attributes", {})
        except ClientError as e:
            logger.error(f"Failed to reset checkpoint status: {e}")
            raise IngestionControlError(f"Failed to reset checkpoint status: {e}")

    def record_run_start(
        self,
        run_id: str,
        source_name: str,
        dataset_name: Optional[str] = None,
        dataset: Optional[str] = None,
        mode: str = "incremental",
        requested_date_range: Optional[Dict[str, str]] = None,
        pipeline_version: str = "1.2.0"
    ):
        """Record run start; auto-recovers stale RUNNING lease, then updates status to RUNNING."""
        target_dataset = dataset_name or dataset or "default"
        self.recover_stale_run_if_needed(source_name, target_dataset)
        now_iso = datetime.now(timezone.utc).isoformat()
        range_str = f"{requested_date_range.get('start', '')} to {requested_date_range.get('end', '')}" if requested_date_range else "auto"
        try:
            self.table.update_item(
                Key={'source_name': source_name, 'dataset_name': target_dataset},
                UpdateExpression="SET #s = :status, last_run_id = :run_id, start_time = :time, last_run_mode = :m, requested_range = :r, pipeline_version = :v ADD attempt_count :one",
                ExpressionAttributeNames={'#s': 'status'},
                ExpressionAttributeValues={
                    ':status': 'RUNNING',
                    ':run_id': run_id,
                    ':time': now_iso,
                    ':m': mode,
                    ':r': range_str,
                    ':v': pipeline_version,
                    ':one': 1
                }
            )
        except ClientError as e:
            logger.warning(f"Failed to record run start in control table: {e}")

    def record_run_failure(
        self,
        run_id: str,
        source_name: str,
        dataset_name: Optional[str] = None,
        dataset: Optional[str] = None,
        error_message: str = "Unknown error"
    ):
        """Record run failure without advancing checkpoint; safe for retries."""
        target_dataset = dataset_name or dataset or "default"
        now_iso = datetime.now(timezone.utc).isoformat()
        try:
            self.table.update_item(
                Key={'source_name': source_name, 'dataset_name': target_dataset},
                UpdateExpression="SET #s = :status, end_time = :time, failure_reason = :err, failed_run_id = :rid",
                ExpressionAttributeNames={'#s': 'status'},
                ExpressionAttributeValues={
                    ':status': 'FAILED',
                    ':time': now_iso,
                    ':err': str(error_message)[:1000],
                    ':rid': run_id
                }
            )
            logger.warning(f"Recorded run failure for {source_name}/{target_dataset}; checkpoint preserved for safe retry.")
        except ClientError as e:
            logger.warning(f"Failed to record run failure in control table: {e}")

    # Backward compatibility alias
    def record_run_end(self, source_name: str, dataset_name: Optional[str] = None, status: str = "FAILED", dataset: Optional[str] = None):
        target_dataset = dataset_name or dataset or "default"
        if status == "FAILED":
            self.record_run_failure(run_id="unknown", source_name=source_name, dataset_name=target_dataset)

    def get_overlap_days(self, source_name: str) -> int:
        """Retrieve the configured lookback/overlap days per source to handle late-arriving data."""
        source_configs = {
            'pvdaq': 0,        # Static historical dataset (0 days)
            'nasa_power': 7,   # 2-4 day assimilation lag (7 days)
            'nsrdb': 30,       # Monthly/annual satellite calibration (30 days)
            'eia': 90,         # 60-day lag + quarterly revisions (90 days)
            'eia923': 90,
            'eia861m': 90,
        }
        return source_configs.get(source_name, self.default_overlap_days)

    def calculate_next_window(
        self,
        source_name: str,
        dataset_name: str,
        mode: str = "incremental",
        explicit_start: Optional[str] = None,
        explicit_end: Optional[str] = None
    ) -> Tuple[datetime, datetime]:
        """
        Calculate the exact start and end datetimes for execution window based on mode:
        - bootstrap: Uses explicit_start or 5-year origin to explicit_end or now.
        - incremental: Starts from (last_watermark - overlap_days) up to now.
        - backfill: Uses explicit_start to explicit_end without altering regular watermark.
        - reprocess: Uses explicit_start to explicit_end for target partitions.
        - dry-run: Computes window without persisting state.
        """
        now = datetime.now(timezone.utc)

        if mode in ("backfill", "reprocess") and explicit_start and explicit_end:
            s_dt = datetime.fromisoformat(explicit_start.replace('Z', '+00:00'))
            e_dt = datetime.fromisoformat(explicit_end.replace('Z', '+00:00'))
            return s_dt, e_dt

        if mode == "bootstrap":
            s_dt = datetime.fromisoformat(explicit_start.replace('Z', '+00:00')) if explicit_start else datetime(2019, 1, 1, tzinfo=timezone.utc)
            e_dt = datetime.fromisoformat(explicit_end.replace('Z', '+00:00')) if explicit_end else now
            return s_dt, e_dt

        # Incremental mode:
        watermark = self.get_checkpoint(source_name, dataset_name)
        watermark_str = watermark.get('watermark_date', '1970-01-01T00:00:00Z')

        try:
            last_watermark_dt = datetime.fromisoformat(watermark_str.replace('Z', '+00:00'))
        except ValueError:
            last_watermark_dt = datetime(1970, 1, 1, tzinfo=timezone.utc)

        overlap_days = self.get_overlap_days(source_name)
        start_date = last_watermark_dt - timedelta(days=overlap_days)
        end_date = datetime.fromisoformat(explicit_end.replace('Z', '+00:00')) if explicit_end else now

        return start_date, end_date

    # =========================================================================
    # Partition-Level Inventory, Change Detection & Restartable Commit Logic
    # =========================================================================

    def _get_partition_composite_key(self, dataset_name: str, partition_key: str) -> str:
        """Helper to store partition items under dataset_name#partition#partition_key sort key."""
        return f"{dataset_name}#partition#{partition_key}"

    def get_partition_state(self, source_name: str, dataset_name: str, partition_key: str) -> Dict[str, Any]:
        """Fetch partition registration state."""
        sort_key = self._get_partition_composite_key(dataset_name, partition_key)
        try:
            resp = self.table.get_item(Key={'source_name': source_name, 'dataset_name': sort_key})
            return resp.get('Item', {})
        except ClientError as e:
            logger.warning(f"Could not read partition state for {partition_key}: {e}")
            return {}

    def is_partition_changed(
        self,
        source_name: str,
        dataset_name: str,
        partition_key: str,
        etag: str,
        size_bytes: int
    ) -> bool:
        """Determine if source partition is new or modified since last committed checkpoint."""
        item = self.get_partition_state(source_name, dataset_name, partition_key)
        if not item or item.get('status') != 'COMMITTED':
            return True
        if item.get('etag') != etag or item.get('size_bytes') != size_bytes:
            return True
        return False

    def record_partition_discovered(
        self,
        source_name: str,
        dataset_name: str,
        partition_key: str,
        etag: str,
        size_bytes: int,
        last_modified: str
    ):
        """Record partition discovery without advancing commitment checkpoint."""
        sort_key = self._get_partition_composite_key(dataset_name, partition_key)
        try:
            self.table.put_item(
                Item={
                    'source_name': source_name,
                    'dataset_name': sort_key,
                    'partition_key': partition_key,
                    'etag': etag,
                    'size_bytes': size_bytes,
                    'source_last_modified': last_modified,
                    'status': 'DISCOVERED',
                    'discovered_at': datetime.now(timezone.utc).isoformat()
                }
            )
        except ClientError as e:
            logger.warning(f"Failed to record partition discovery: {e}")

    def record_partition_processing(
        self,
        source_name: str,
        dataset_name: str,
        partition_key: str,
        run_id: str
    ):
        """Transition partition to PROCESSING state."""
        sort_key = self._get_partition_composite_key(dataset_name, partition_key)
        try:
            self.table.update_item(
                Key={'source_name': source_name, 'dataset_name': sort_key},
                UpdateExpression="SET #s = :status, processing_run_id = :rid",
                ExpressionAttributeNames={'#s': 'status'},
                ExpressionAttributeValues={':status': 'PROCESSING', ':rid': run_id}
            )
        except ClientError as e:
            logger.warning(f"Failed to record partition processing state: {e}")

    def commit_partition(
        self,
        source_name: str,
        dataset_name: str,
        partition_key: str,
        run_id: str,
        records_count: int,
        etag: Optional[str] = None,
        size_bytes: Optional[int] = None
    ):
        """Atomically commit partition processing checkpoint upon verified write."""
        sort_key = self._get_partition_composite_key(dataset_name, partition_key)
        item = {
            'source_name': source_name,
            'dataset_name': sort_key,
            'partition_key': partition_key,
            'status': 'COMMITTED',
            'last_successful_run_id': run_id,
            'records_committed': records_count,
            'committed_at': datetime.now(timezone.utc).isoformat()
        }
        if etag:
            item['etag'] = etag
        if size_bytes is not None:
            item['size_bytes'] = size_bytes

        try:
            self.table.put_item(Item=item)
            logger.info(f"Committed partition checkpoint for {partition_key} (run_id: {run_id})")
        except ClientError as e:
            logger.error(f"Failed to commit partition {partition_key}: {e}")
            raise IngestionControlError(f"Failed to commit partition checkpoint: {e}")

    def fail_partition(
        self,
        source_name: str,
        dataset_name: str,
        partition_key: str,
        run_id: str,
        error_message: str
    ):
        """Record partition failure without advancing checkpoint."""
        sort_key = self._get_partition_composite_key(dataset_name, partition_key)
        try:
            self.table.update_item(
                Key={'source_name': source_name, 'dataset_name': sort_key},
                UpdateExpression="SET #s = :status, error_message = :err, failed_run_id = :rid",
                ExpressionAttributeNames={'#s': 'status'},
                ExpressionAttributeValues={
                    ':status': 'FAILED',
                    ':err': str(error_message)[:1000],
                    ':rid': run_id
                }
            )
            logger.warning(f"Recorded failure for partition {partition_key}; checkpoint NOT advanced.")
        except ClientError as e:
            logger.warning(f"Failed to record partition failure state: {e}")

    # =========================================================================
    # Distributed Single-Writer Lease Lock & Concurrency Protection
    # =========================================================================

    def _get_lock_keys(self, lock_scope: str) -> Dict[str, str]:
        """Generate canonical DynamoDB primary key for a distributed lock."""
        return {
            'source_name': 'LOCK',
            'dataset_name': f"scope#{lock_scope.strip().lower()}"
        }

    def acquire_lock(
        self,
        lock_scope: str,
        owner_id: str,
        execution_id: Optional[str] = None,
        lease_duration_seconds: int = 300
    ) -> Tuple[bool, Optional[str]]:
        """
        Conditionally acquire a lease-based distributed lock for a table, partition, or publisher.
        
        Guarantees single-writer execution via DynamoDB conditional writes:
        - Succeeds if the lock does NOT currently exist.
        - Succeeds (recovers) if the current lock lease has expired (stale-lock recovery).
        - Generates an immutable, monotonic fencing token to prevent stale owners from committing mutations.
        
        Returns:
            Tuple[bool, Optional[str]]: (acquired_status, fencing_token)
        """
        now = datetime.now(timezone.utc)
        now_epoch = int(now.timestamp())
        expires_epoch = now_epoch + lease_duration_seconds
        fencing_token = f"token_{int(now.timestamp()*1000)}_{uuid.uuid4().hex[:8]}"
        keys = self._get_lock_keys(lock_scope)

        item = {
            'source_name': keys['source_name'],
            'dataset_name': keys['dataset_name'],
            'lock_scope': lock_scope,
            'owner_id': owner_id,
            'execution_id': execution_id or owner_id,
            'fencing_token': fencing_token,
            'acquired_at': now.isoformat(),
            'expires_at_epoch': expires_epoch,
            'expires_at_iso': datetime.fromtimestamp(expires_epoch, timezone.utc).isoformat(),
            'lease_duration_seconds': lease_duration_seconds,
            'ttl_expiry': expires_epoch + 86400  # Safety cleanup TTL
        }

        try:
            # Condition: Lock doesn't exist OR current lock lease is expired
            self.table.put_item(
                Item=item,
                ConditionExpression="attribute_not_exists(source_name) OR expires_at_epoch < :now_epoch",
                ExpressionAttributeValues={':now_epoch': now_epoch}
            )
            logger.info(
                f"Distributed lock ACQUIRED: scope='{lock_scope}', owner='{owner_id}', "
                f"token='{fencing_token}', expires_in={lease_duration_seconds}s"
            )
            return True, fencing_token
        except ClientError as e:
            if e.response['Error']['Code'] == 'ConditionalCheckFailedException':
                current_state = self.get_lock_state(lock_scope)
                logger.warning(
                    f"Distributed lock BUSY: scope='{lock_scope}', current_owner='{current_state.get('owner_id')}', "
                    f"expires_at='{current_state.get('expires_at_iso')}'"
                )
                return False, None
            logger.error(f"Failed to acquire distributed lock for '{lock_scope}': {e}")
            raise IngestionControlError(f"DynamoDB error during lock acquisition: {e}")

    def renew_lock(
        self,
        lock_scope: str,
        owner_id: str,
        fencing_token: str,
        extension_seconds: int = 300
    ) -> bool:
        """
        Safely extend an active lock lease, verified by owner_id and fencing_token.
        """
        now = datetime.now(timezone.utc)
        now_epoch = int(now.timestamp())
        new_expires_epoch = now_epoch + extension_seconds
        keys = self._get_lock_keys(lock_scope)

        try:
            self.table.update_item(
                Key=keys,
                UpdateExpression="SET expires_at_epoch = :new_exp, expires_at_iso = :new_exp_iso, last_renewed_at = :now",
                ConditionExpression="owner_id = :owner AND fencing_token = :token AND expires_at_epoch > :now_epoch",
                ExpressionAttributeValues={
                    ':owner': owner_id,
                    ':token': fencing_token,
                    ':now_epoch': now_epoch,
                    ':new_exp': new_expires_epoch,
                    ':new_exp_iso': datetime.fromtimestamp(new_expires_epoch, timezone.utc).isoformat(),
                    ':now': now.isoformat()
                }
            )
            logger.info(f"Distributed lock RENEWED: scope='{lock_scope}', owner='{owner_id}', extended={extension_seconds}s")
            return True
        except ClientError as e:
            if e.response['Error']['Code'] == 'ConditionalCheckFailedException':
                logger.error(f"Cannot renew lock: scope='{lock_scope}' is no longer held by owner='{owner_id}' or has expired")
                return False
            logger.error(f"DynamoDB error renewing lock for '{lock_scope}': {e}")
            raise LockRenewalError(f"Failed to renew distributed lock: {e}")

    def release_lock(
        self,
        lock_scope: str,
        owner_id: str,
        fencing_token: str
    ) -> bool:
        """
        Conditionally release a distributed lock. Only the active owner with valid fencing token can release.
        """
        keys = self._get_lock_keys(lock_scope)
        try:
            self.table.delete_item(
                Key=keys,
                ConditionExpression="owner_id = :owner AND fencing_token = :token",
                ExpressionAttributeValues={
                    ':owner': owner_id,
                    ':token': fencing_token
                }
            )
            logger.info(f"Distributed lock RELEASED: scope='{lock_scope}', owner='{owner_id}', token='{fencing_token}'")
            return True
        except ClientError as e:
            if e.response['Error']['Code'] == 'ConditionalCheckFailedException':
                logger.warning(
                    f"Lock release skipped: scope='{lock_scope}' was already released or stolen by another owner."
                )
                return False
            logger.error(f"DynamoDB error releasing lock for '{lock_scope}': {e}")
            raise IngestionControlError(f"Failed to release distributed lock: {e}")

    def get_lock_state(self, lock_scope: str) -> Dict[str, Any]:
        """Inspect the current distributed lock state for a given scope."""
        keys = self._get_lock_keys(lock_scope)
        try:
            resp = self.table.get_item(Key=keys)
            return resp.get('Item', {})
        except ClientError as e:
            logger.warning(f"Error fetching lock state for '{lock_scope}': {e}")
            return {}

    def is_lock_stale(self, lock_scope: str) -> bool:
        """Determine whether an existing lock lease has expired."""
        lock = self.get_lock_state(lock_scope)
        if not lock:
            return False
        expires_epoch = lock.get('expires_at_epoch', 0)
        return int(datetime.now(timezone.utc).timestamp()) > expires_epoch

    @contextmanager
    def distributed_lock(
        self,
        lock_scope: str,
        owner_id: str,
        execution_id: Optional[str] = None,
        lease_duration_seconds: int = 300,
        fail_fast: bool = True
    ) -> Generator[str, None, None]:
        """
        Python context manager for safe distributed single-writer execution.
        
        Usage:
            with control.distributed_lock('publish_redshift#solar_analytics', owner_id='job_run_123') as token:
                # Execute critical mutations safely
                publish_data(fencing_token=token)
        """
        acquired, token = self.acquire_lock(
            lock_scope=lock_scope,
            owner_id=owner_id,
            execution_id=execution_id,
            lease_duration_seconds=lease_duration_seconds
        )
        if not acquired:
            msg = f"CONCURRENCY ABORT: Could not acquire distributed lock for scope '{lock_scope}' (owned by another process)."
            if fail_fast:
                raise LockAcquisitionError(msg)
            else:
                logger.error(msg)
                return

        try:
            yield token
        finally:
            try:
                self.release_lock(lock_scope=lock_scope, owner_id=owner_id, fencing_token=token)
            except Exception as e:
                logger.warning(f"Failed to cleanly release lock '{lock_scope}' on exit: {e}")

