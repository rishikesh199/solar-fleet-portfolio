"""
Benchmark Stage Orchestrator — 3-Stage Progressive Scale Strategy
Enterprise Solar Fleet Data Platform

Orchestrates isolated execution of the 3-stage workload strategy:
1. Stage 1: 10 GB  (Smoke Test & Baseline Measurement)
2. Stage 2: 100 GB (Optimized Intermediate Scale Test)
3. Stage 3: 1 TB   (Final Stress Test Peak)

Key Features:
- Sequential Progression: Progresses only when the prior stage passes data quality & Delta validation.
- Immediate Failure Halt: Halts immediately if any stage fails.
- Hard Spending Cap: Strict budget ceiling of $54.00 for the entire 3-stage campaign.
- Absolute Isolation: All benchmark inputs and lakehouse tables are scoped to
  `s3://<bucket>/scale-tests/run_<run_id>/`, never touching normal DEV tables.
"""

import time
import uuid
from typing import Dict, Any, List, Optional

# 3-Stage Progressive Workload Strategy
THREE_STAGE_TARGETS: List[Dict[str, Any]] = [
    {
        "stage": 1,
        "name": "Stage 1: 10 GB Smoke Test",
        "target_gb": 10.0,
        "workers": 5,
        "worker_type": "G.1X",
        "total_dpus": 5,
        "shuffle_partitions": 200,
        "est_runtime_min": 6.0,
        "est_compute_cost": 0.22,
        "purpose": "Establish initial baseline, verify isolated pipeline and metrics capture."
    },
    {
        "stage": 2,
        "name": "Stage 2: 100 GB Intermediate Scale",
        "target_gb": 100.0,
        "workers": 15,
        "worker_type": "G.1X",
        "total_dpus": 15,
        "shuffle_partitions": 400,
        "est_runtime_min": 18.0,
        "est_compute_cost": 1.98,
        "purpose": "Optimize Spark execution using Stage 1 shuffle/memory evidence before 1 TB."
    },
    {
        "stage": 3,
        "name": "Stage 3: 1 TB Stress Test",
        "target_gb": 1000.0,
        "workers": 50,
        "worker_type": "G.2X",
        "total_dpus": 100,
        "shuffle_partitions": 4000,
        "est_runtime_min": 48.0,
        "est_compute_cost": 35.20,
        "purpose": "Final high-volume stress test and horizontal scaling verification."
    }
]


def get_3stage_budget_summary() -> Dict[str, Any]:
    """Calculate the consolidated budget for the 3-stage progressive strategy."""
    compute_cost = sum(s["est_compute_cost"] for s in THREE_STAGE_TARGETS)
    # Temporary S3 storage for benchmark data (~1.11 TB active during testing)
    s3_storage_cost = 1.70
    # S3 PUT/GET/LIST API request charges
    s3_requests_cost = 3.50
    # CloudWatch metrics and log ingestion
    monitoring_cost = 2.40

    baseline_total = compute_cost + s3_storage_cost + s3_requests_cost + monitoring_cost
    retry_buffer_20pct = round(baseline_total * 0.20, 2)
    max_spending_cap = round(baseline_total + retry_buffer_20pct, 2)

    return {
        "strategy": "3-Stage Progressive Workload (10 GB -> 100 GB -> 1 TB)",
        "stages_count": len(THREE_STAGE_TARGETS),
        "stage_targets_gb": [s["target_gb"] for s in THREE_STAGE_TARGETS],
        "total_compute_cost": round(compute_cost, 2),
        "total_s3_storage_cost": round(s3_storage_cost, 2),
        "total_s3_requests_cost": round(s3_requests_cost, 2),
        "total_monitoring_cost": round(monitoring_cost, 2),
        "baseline_total_cost": round(baseline_total, 2),
        "retry_buffer_20pct": retry_buffer_20pct,
        "maximum_proposed_spending_cap": max_spending_cap,
    }


class BenchmarkExecutionManager:
    """Manages sequential stage progression, budget tracking, and failure guardrails."""

    def __init__(self, bucket_name: str, spending_cap: float = 54.00):
        self.bucket_name = bucket_name
        self.spending_cap = spending_cap
        self.cumulative_spend = 0.0
        self.completed_stages: List[int] = []
        self.stage_results: Dict[int, Dict[str, Any]] = {}

    def get_run_prefixes(self, run_id: str) -> Dict[str, str]:
        """Returns isolated S3 prefixes for a specific benchmark run."""
        base = f"s3://{self.bucket_name}/scale-tests/run_{run_id}/"
        return {
            "base": base,
            "input": f"{base}input/",
            "bronze": f"{base}bronze/",
            "silver": f"{base}silver/",
            "gold": f"{base}gold/",
            "output": f"{base}output/",
        }

    def validate_next_stage(self, stage_num: int) -> bool:
        """Enforces strict sequential order (1 -> 2 -> 3)."""
        if stage_num == 1:
            return True
        prev_stage = stage_num - 1
        return prev_stage in self.completed_stages and self.stage_results.get(prev_stage, {}).get("status") == "PASS"

    def record_stage_execution(
        self, stage_num: int, actual_cost: float, status: str, metrics: Optional[Dict[str, Any]] = None
    ) -> Dict[str, Any]:
        """Records stage result and updates cumulative budget accounting."""
        if self.cumulative_spend + actual_cost > self.spending_cap:
            raise RuntimeError(
                f"BUDGET CAP EXCEEDED: Cannot execute stage {stage_num}. "
                f"Cumulative spend ${self.cumulative_spend:.2f} + ${actual_cost:.2f} > cap ${self.spending_cap:.2f}"
            )

        self.cumulative_spend += actual_cost
        result = {
            "stage": stage_num,
            "status": status,
            "cost": actual_cost,
            "cumulative_spend": self.cumulative_spend,
            "metrics": metrics or {},
        }
        self.stage_results[stage_num] = result
        if status == "PASS":
            self.completed_stages.append(stage_num)
        return result
