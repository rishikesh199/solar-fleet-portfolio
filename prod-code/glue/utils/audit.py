"""Audit logging utility for data pipeline observability.

Provides a context manager for tracking job execution details, durations,
and data volumes, writing the results to DynamoDB, Delta Lake, and CloudWatch.
"""
import logging
import time
from datetime import datetime, timezone
from typing import Optional, Dict, Any

import boto3

try:
    from pyspark.sql import SparkSession
    from pyspark.sql.types import StructType, StructField, StringType, LongType, TimestampType
    HAS_PYSPARK = True
except ImportError:
    SparkSession = Any
    HAS_PYSPARK = False

logger = logging.getLogger(__name__)

class AuditLogger:
    """Context manager for full lifecycle pipeline auditing."""

    def __init__(
        self,
        spark: Optional[Any],
        run_id: str,
        source_system: str,
        dataset: str,
        job_name: str,
        environment: str,
        dynamodb_table_name: str,
        delta_audit_path: str
    ):
        self.spark = spark
        self.run_id = run_id
        self.source_system = source_system
        self.dataset = dataset
        self.job_name = job_name
        self.environment = environment
        self.dynamodb_table_name = dynamodb_table_name
        self.delta_audit_path = delta_audit_path
        
        self.start_time: Optional[datetime] = None
        self.end_time: Optional[datetime] = None
        self.duration_seconds: float = 0.0
        
        self.records_read: int = 0
        self.records_written: int = 0
        self.records_quarantined: int = 0
        self.records_failed: int = 0
        self.status: str = "INITIALIZED"
        self.error_message: Optional[str] = None
        
        self.dynamodb = boto3.resource('dynamodb')
        self.cloudwatch = boto3.client('cloudwatch')

    def __enter__(self):
        self.start_time = datetime.now(timezone.utc)
        self.status = "RUNNING"
        self._write_to_dynamo()
        return self

    def __exit__(self, exc_type, exc_val, exc_tb):
        self.end_time = datetime.now(timezone.utc)
        self.duration_seconds = (self.end_time - self.start_time).total_seconds()
        
        if exc_type is not None:
            self.status = "FAILED"
            self.error_message = f"{exc_type.__name__}: {str(exc_val)}"
            logger.error(f"Job failed: {self.error_message}")
        else:
            self.status = "SUCCESS"
            logger.info(f"Job {self.job_name} completed successfully in {self.duration_seconds:.2f}s")
            
        self._write_to_dynamo()
        self._write_to_delta()
        self.publish_metrics()
        
        return False

    def update_metrics(
        self, 
        records_read: int = 0, 
        records_written: int = 0, 
        records_quarantined: int = 0,
        records_failed: int = 0
    ):
        """Update data volume metrics during execution."""
        self.records_read += records_read
        self.records_written += records_written
        self.records_quarantined += records_quarantined
        self.records_failed += records_failed

    def _get_audit_record(self) -> Dict[str, Any]:
        """Format the current state into an audit dictionary matching DynamoDB schema."""
        ts = self.start_time.isoformat() if self.start_time else datetime.now(timezone.utc).isoformat()
        return {
            "run_id": self.run_id,
            "timestamp": ts,
            "source_system": self.source_system,
            "dataset": self.dataset,
            "job_name": self.job_name,
            "environment": self.environment,
            "start_time": self.start_time.isoformat() if self.start_time else None,
            "end_time": self.end_time.isoformat() if self.end_time else None,
            "duration_seconds": int(self.duration_seconds),
            "status": self.status,
            "records_read": self.records_read,
            "records_written": self.records_written,
            "records_quarantined": self.records_quarantined,
            "records_failed": self.records_failed,
            "error_message": self.error_message
        }

    def _write_to_dynamo(self):
        """Persist state to DynamoDB for real-time tracking."""
        if not self.dynamodb_table_name:
            return
        try:
            table = self.dynamodb.Table(self.dynamodb_table_name)
            record = self._get_audit_record()
            record = {k: v for k, v in record.items() if v is not None}
            table.put_item(Item=record)
        except Exception as e:
            logger.error(f"Failed to write audit to DynamoDB: {e}")

    def _write_to_delta(self):
        """Append final audit record to Delta lake on S3."""
        if not HAS_PYSPARK or self.spark is None:
            logger.info("PySpark not active, skipping Delta audit append.")
            return
        try:
            record = self._get_audit_record()
            if record["start_time"]:
                record["start_time"] = datetime.fromisoformat(record["start_time"])
            if record["end_time"]:
                record["end_time"] = datetime.fromisoformat(record["end_time"])

            schema = StructType([
                StructField("run_id", StringType(), False),
                StructField("source_system", StringType(), True),
                StructField("dataset", StringType(), True),
                StructField("job_name", StringType(), True),
                StructField("environment", StringType(), True),
                StructField("start_time", TimestampType(), True),
                StructField("end_time", TimestampType(), True),
                StructField("duration_seconds", LongType(), True),
                StructField("status", StringType(), True),
                StructField("records_read", LongType(), True),
                StructField("records_written", LongType(), True),
                StructField("records_quarantined", LongType(), True),
                StructField("records_failed", LongType(), True),
                StructField("error_message", StringType(), True)
            ])
            
            df = self.spark.createDataFrame([record], schema)
            df.write.format("delta").mode("append").save(self.delta_audit_path)
        except Exception as e:
            logger.error(f"Failed to write audit to Delta: {e}")

    def publish_metrics(self):
        """Publish key execution metrics to CloudWatch."""
        try:
            dimensions = [
                {'Name': 'Environment', 'Value': self.environment},
                {'Name': 'JobName', 'Value': self.job_name},
                {'Name': 'Dataset', 'Value': self.dataset}
            ]
            
            metrics = [
                {
                    'MetricName': 'DurationSeconds',
                    'Value': self.duration_seconds,
                    'Unit': 'Seconds',
                    'Dimensions': dimensions
                },
                {
                    'MetricName': 'RecordsRead',
                    'Value': self.records_read,
                    'Unit': 'Count',
                    'Dimensions': dimensions
                },
                {
                    'MetricName': 'RecordsWritten',
                    'Value': self.records_written,
                    'Unit': 'Count',
                    'Dimensions': dimensions
                },
                {
                    'MetricName': 'SuccessFlag',
                    'Value': 1 if self.status == "SUCCESS" else 0,
                    'Unit': 'Count',
                    'Dimensions': dimensions
                }
            ]
            
            self.cloudwatch.put_metric_data(
                Namespace="SolarFleet/DataPipeline",
                MetricData=metrics
            )
        except Exception as e:
            logger.error(f"Failed to publish metrics to CloudWatch: {e}")


# Backward-compatibility aliases for legacy Glue jobs
Logger = AuditLogger


def log_record_counts(log_target: Any, count: int) -> None:
    """Helper to log record counts for both AuditLogger instances and standard Loggers."""
    if hasattr(log_target, "update_metrics"):
        log_target.update_metrics(records_written=count)
    if hasattr(log_target, "info"):
        log_target.info(f"Processed record count: {count}")
    else:
        logger.info(f"Processed record count: {count}")

