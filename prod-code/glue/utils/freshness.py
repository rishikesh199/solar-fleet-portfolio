"""Data Freshness, SLA Monitoring and Late-Arrival Telemetry.

Tracks source data lag, ingestion latency, and Gold serving freshness against
agreed SLA thresholds, publishing actionable CloudWatch telemetry.
"""
import logging
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Dict, Any, Optional, List

import boto3
from botocore.exceptions import ClientError

logger = logging.getLogger(__name__)


# SLA Freshness thresholds (in hours) per source dataset
SLA_FRESHNESS_THRESHOLDS = {
    'pvdaq': {
        'expected_refresh_hours': 8760,  # Benchmark historical archive
        'sla_threshold_hours': 17520,
        'description': 'NREL OEDI PVDAQ Fleet Telemetry'
    },
    'nasa_power': {
        'expected_refresh_hours': 72,    # 3-day satellite assimilation
        'sla_threshold_hours': 120,      # 5-day breach boundary
        'description': 'NASA POWER Hourly Solar Irradiance'
    },
    'nsrdb': {
        'expected_refresh_hours': 720,   # Monthly PSM aggregate
        'sla_threshold_hours': 1440,     # 60-day breach boundary
        'description': 'NREL NSRDB Satellite Solar Model'
    },
    'eia': {
        'expected_refresh_hours': 720,   # Monthly electric power survey
        'sla_threshold_hours': 2160,     # 90-day boundary (quarterly revisions)
        'description': 'US EIA Monthly Generation & Retail Rates'
    }
}


@dataclass
class DatasetFreshnessReport:
    source_name: str
    dataset_name: str
    latest_event_timestamp: Optional[datetime]
    latest_ingestion_timestamp: Optional[datetime]
    latest_gold_publish_timestamp: Optional[datetime]
    data_lag_hours: float
    expected_refresh_hours: int
    sla_threshold_hours: int
    is_sla_breached: bool
    status_summary: str


def parse_watermark_datetime(val: Any) -> Optional[datetime]:
    """Robustly parse datetime from string formats (ISO8601, YYYY-MM-DD, YYYY-MM) or datetime."""
    if not val:
        return None
    if isinstance(val, datetime):
        return val if val.tzinfo else val.replace(tzinfo=timezone.utc)
    s = str(val).strip()
    if not s or s.startswith("1970"):
        return None
    try:
        if s.endswith("Z"):
            s = s[:-1] + "+00:00"
        if len(s) == 7:  # YYYY-MM
            return datetime.strptime(s, "%Y-%m").replace(tzinfo=timezone.utc)
        dt = datetime.fromisoformat(s)
        return dt if dt.tzinfo else dt.replace(tzinfo=timezone.utc)
    except Exception:
        try:
            return datetime.strptime(s[:10], "%Y-%m-%d").replace(tzinfo=timezone.utc)
        except Exception:
            return None


class FreshnessMonitor:
    """Calculates dataset freshness and records CloudWatch SLA metrics."""

    def __init__(self, aws_region: str = 'us-east-1', environment: str = 'dev'):
        self.region = aws_region
        self.environment = environment
        self.cloudwatch = boto3.client('cloudwatch', region_name=aws_region)
        self.metric_namespace = f"SolarFleet/DataPlatform/{environment}"

    def calculate_freshness(
        self,
        source_name: str,
        dataset_name: str,
        latest_event_time: Any,
        latest_ingestion_time: Any = None,
        latest_gold_publish_time: Any = None
    ) -> DatasetFreshnessReport:
        """Evaluate data freshness lag and check SLA thresholds."""
        now = datetime.now(timezone.utc)
        cfg = SLA_FRESHNESS_THRESHOLDS.get(source_name.lower(), {
            'expected_refresh_hours': 24,
            'sla_threshold_hours': 48,
            'description': 'Generic Dataset'
        })

        parsed_event_dt = parse_watermark_datetime(latest_event_time)

        if parsed_event_dt:
            lag_seconds = max(0.0, (now - parsed_event_dt).total_seconds())
            lag_hours = round(lag_seconds / 3600.0, 2)
        else:
            lag_hours = 999999.0


        is_breach = lag_hours > cfg['sla_threshold_hours']
        if is_breach:
            status = f"SLA_BREACH: Lag of {lag_hours}h exceeds {cfg['sla_threshold_hours']}h threshold"
        elif lag_hours > cfg['expected_refresh_hours']:
            status = f"WARN_DELAYED: Lag of {lag_hours}h exceeds expected {cfg['expected_refresh_hours']}h refresh"
        else:
            status = f"HEALTHY: Lag of {lag_hours}h is within SLA ({cfg['sla_threshold_hours']}h)"

        return DatasetFreshnessReport(
            source_name=source_name,
            dataset_name=dataset_name,
            latest_event_timestamp=latest_event_time,
            latest_ingestion_timestamp=latest_ingestion_time,
            latest_gold_publish_timestamp=latest_gold_publish_time,
            data_lag_hours=lag_hours,
            expected_refresh_hours=cfg['expected_refresh_hours'],
            sla_threshold_hours=cfg['sla_threshold_hours'],
            is_sla_breached=is_breach,
            status_summary=status
        )

    def publish_freshness_metrics(self, report: DatasetFreshnessReport):
        """Publish CloudWatch metrics for data lag and SLA breach alerts."""
        metric_data = [
            {
                'MetricName': 'DataLagHours',
                'Dimensions': [
                    {'Name': 'SourceSystem', 'Value': report.source_name},
                    {'Name': 'DatasetName', 'Value': report.dataset_name},
                    {'Name': 'Environment', 'Value': self.environment}
                ],
                'Value': report.data_lag_hours,
                'Unit': 'None'
            },
            {
                'MetricName': 'SLABreachStatus',
                'Dimensions': [
                    {'Name': 'SourceSystem', 'Value': report.source_name},
                    {'Name': 'DatasetName', 'Value': report.dataset_name},
                    {'Name': 'Environment', 'Value': self.environment}
                ],
                'Value': 1.0 if report.is_sla_breached else 0.0,
                'Unit': 'Count'
            }
        ]

        try:
            self.cloudwatch.put_metric_data(
                Namespace=self.metric_namespace,
                MetricData=metric_data
            )
            logger.info(f"Published CloudWatch freshness metrics for {report.source_name}/{report.dataset_name}: lag={report.data_lag_hours}h, breach={report.is_sla_breached}")
        except ClientError as e:
            logger.warning(f"Failed to publish CloudWatch freshness metrics: {e}")

    def publish_late_arrival_telemetry(
        self,
        source_name: str,
        dataset_name: str,
        late_record_count: int,
        max_latency_hours: float
    ):
        """Emit telemetry when records arrive with timestamps older than the nominal watermark."""
        if late_record_count <= 0:
            return

        metric_data = [
            {
                'MetricName': 'LateArrivingRecordCount',
                'Dimensions': [
                    {'Name': 'SourceSystem', 'Value': source_name},
                    {'Name': 'DatasetName', 'Value': dataset_name},
                    {'Name': 'Environment', 'Value': self.environment}
                ],
                'Value': float(late_record_count),
                'Unit': 'Count'
            },
            {
                'MetricName': 'LateRecordMaxLatencyHours',
                'Dimensions': [
                    {'Name': 'SourceSystem', 'Value': source_name},
                    {'Name': 'DatasetName', 'Value': dataset_name},
                    {'Name': 'Environment', 'Value': self.environment}
                ],
                'Value': max_latency_hours,
                'Unit': 'None'
            }
        ]

        try:
            self.cloudwatch.put_metric_data(
                Namespace=self.metric_namespace,
                MetricData=metric_data
            )
            logger.info(
                f"Published late-arrival metrics for {source_name}/{dataset_name}: "
                f"count={late_record_count}, max_latency={max_latency_hours}h"
            )
        except ClientError as e:
            logger.warning(f"Failed to publish CloudWatch late-arrival metrics: {e}")
