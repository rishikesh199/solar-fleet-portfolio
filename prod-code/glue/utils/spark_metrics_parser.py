"""
Spark Event Log Metrics Parser
Enterprise Solar Fleet Data Platform

Parses raw Spark event logs from S3 or local storage to extract verified,
empirically grounded execution metrics:
- Task metrics: Completed, Failed, Retried
- Shuffle metrics: Remote Bytes Read, Local Bytes Read, Total Shuffle Read Bytes, Shuffle Write Bytes
- Spill metrics: Memory Bytes Spilled, Disk Bytes Spilled
- Resource utilization: Executor Run Time, JVM GC Time, GC Overhead %
- Task Skew analysis: Task duration distribution (Min, Max, Median, Skew Ratio)
"""

import json
import logging
from typing import Dict, Any, List, Optional
import statistics

logger = logging.getLogger(__name__)


def parse_spark_event_log(event_stream) -> Dict[str, Any]:
    """
    Parses a line-delimited Spark event log stream.
    
    Args:
        event_stream: An iterable yielding text lines from the event log.
        
    Returns:
        Dict containing verified execution telemetry.
    """
    tasks_completed = 0
    tasks_failed = 0
    shuffle_remote_bytes = 0
    shuffle_local_bytes = 0
    shuffle_records_read = 0
    shuffle_write_bytes = 0
    shuffle_records_written = 0
    memory_spill_bytes = 0
    disk_spill_bytes = 0
    executor_run_time_ms = 0
    jvm_gc_time_ms = 0
    task_durations_ms: List[int] = []

    for line in event_stream:
        if not line:
            continue
        if isinstance(line, bytes):
            line = line.decode("utf-8", errors="ignore")
        line = line.strip()
        if not line:
            continue

        try:
            ev = json.loads(line)
        except Exception:
            continue

        ev_type = ev.get("Event")
        if ev_type == "SparkListenerTaskEnd":
            tasks_completed += 1
            info = ev.get("Task Info", {})
            if info.get("Failed", False):
                tasks_failed += 1

            launch_t = info.get("Launch Time", 0)
            finish_t = info.get("Finish Time", 0)
            duration = info.get("Duration") or (finish_t - launch_t if finish_t > launch_t else 0)
            if duration > 0:
                task_durations_ms.append(duration)

            metrics = ev.get("Task Metrics", {})
            memory_spill_bytes += metrics.get("Memory Bytes Spilled", 0)
            disk_spill_bytes += metrics.get("Disk Bytes Spilled", 0)
            executor_run_time_ms += metrics.get("Executor Run Time", 0)
            jvm_gc_time_ms += metrics.get("JVM GC Time", 0)

            # In Spark 3.x, Shuffle Read Metrics uses Remote Bytes Read and Local Bytes Read
            sr = metrics.get("Shuffle Read Metrics", {})
            shuffle_remote_bytes += sr.get("Remote Bytes Read", 0)
            shuffle_local_bytes += sr.get("Local Bytes Read", 0)
            shuffle_records_read += sr.get("Total Records Read", 0)

            sw = metrics.get("Shuffle Write Metrics", {})
            shuffle_write_bytes += sw.get("Shuffle Bytes Written", 0)
            shuffle_records_written += sw.get("Shuffle Records Written", 0)

    total_shuffle_read_bytes = shuffle_remote_bytes + shuffle_local_bytes

    # Compute task skew metrics
    skew_metrics = {
        "min_duration_ms": 0,
        "max_duration_ms": 0,
        "median_duration_ms": 0,
        "mean_duration_ms": 0.0,
        "skew_ratio": 1.0,
    }
    if task_durations_ms:
        min_d = min(task_durations_ms)
        max_d = max(task_durations_ms)
        med_d = statistics.median(task_durations_ms)
        mean_d = statistics.mean(task_durations_ms)
        skew_ratio = round(max_d / max(1.0, med_d), 2)
        skew_metrics = {
            "min_duration_ms": min_d,
            "max_duration_ms": max_d,
            "median_duration_ms": round(med_d, 1),
            "mean_duration_ms": round(mean_d, 1),
            "skew_ratio": skew_ratio,
        }

    gc_overhead_pct = round((jvm_gc_time_ms / max(1, executor_run_time_ms)) * 100.0, 2)

    return {
        "tasks_completed": tasks_completed,
        "tasks_failed": tasks_failed,
        "failure_rate_pct": round((tasks_failed / max(1, tasks_completed)) * 100.0, 4),
        "shuffle_read_remote_mb": round(shuffle_remote_bytes / (1024 * 1024), 2),
        "shuffle_read_local_mb": round(shuffle_local_bytes / (1024 * 1024), 2),
        "total_shuffle_read_mb": round(total_shuffle_read_bytes / (1024 * 1024), 2),
        "total_shuffle_read_records": shuffle_records_read,
        "total_shuffle_write_mb": round(shuffle_write_bytes / (1024 * 1024), 2),
        "total_shuffle_write_records": shuffle_records_written,
        "memory_spill_bytes": memory_spill_bytes,
        "disk_spill_bytes": disk_spill_bytes,
        "total_executor_runtime_sec": round(executor_run_time_ms / 1000.0, 2),
        "total_jvm_gc_time_sec": round(jvm_gc_time_ms / 1000.0, 2),
        "jvm_gc_overhead_pct": gc_overhead_pct,
        "task_skew": skew_metrics,
    }


def parse_spark_event_log_from_s3(s3_client, bucket: str, key: str) -> Dict[str, Any]:
    """Downloads and parses a Spark event log directly from an S3 object."""
    resp = s3_client.get_object(Bucket=bucket, Key=key)
    return parse_spark_event_log(resp["Body"].iter_lines())
