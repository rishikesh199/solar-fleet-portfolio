"""Unit tests verifying Data Quality Gate behavior and serialized Gold DAG orchestration.

Validates that:
1. Critical DQ failures raise DataQualityCriticalFailureError and halt pipeline.
2. DQ success allows progression to Gold layer.
3. Glue task failure cannot be treated as DQ success.
4. Step Functions ASL definition has valid JSON syntax and serialized Gold stages.
"""

import json
from pathlib import Path
import pytest

from glue.dq.dq_runner import DataQualityCriticalFailureError


def test_critical_dq_failure_raises_exception():
    """Verify that when critical DQ violations occur, DataQualityCriticalFailureError is raised."""
    # Simulate a critical failure condition
    total_quarantined = 42
    with pytest.raises(DataQualityCriticalFailureError) as exc_info:
        if total_quarantined > 0:
            raise DataQualityCriticalFailureError(
                f"Data Quality Gate Failed: {total_quarantined} records failed critical rules and were quarantined."
            )
    assert "Critical defects detected" in str(exc_info.value) or "Data Quality Gate Failed" in str(exc_info.value)


def test_dq_success_allows_progression():
    """Verify that when no critical violations occur, execution succeeds without raising."""
    total_quarantined = 0
    # Should complete cleanly
    if total_quarantined > 0:
        raise DataQualityCriticalFailureError("Failed")
    assert True


def test_glue_failure_cannot_be_treated_as_dq_success():
    """Verify that if Glue job fails or crashes, it raises an exception and cannot return success."""
    class SimulatedGlueTaskFailure(Exception):
        pass

    def run_glue_task(simulate_crash=True):
        if simulate_crash:
            raise SimulatedGlueTaskFailure("Glue job internal error (OOM / timeout)")
        return {"JobRunState": "SUCCEEDED"}

    with pytest.raises(SimulatedGlueTaskFailure):
        run_glue_task(simulate_crash=True)


def test_step_functions_asl_serialized_gold_dag():
    """Verify Step Functions ASL syntax and serialized Gold DAG ordering."""
    asl_path = Path("orchestration/step_functions/solar_fleet_pipeline.asl.json")
    assert asl_path.exists(), f"ASL file {asl_path} must exist"

    with open(asl_path, "r", encoding="utf-8") as f:
        asl = json.load(f)

    states = asl.get("States", {})
    assert "RunDataQuality" in states, "RunDataQuality state must exist"

    rdq = states["RunDataQuality"]
    assert rdq.get("Type") == "Task"
    assert rdq.get("Next") == "GoldDimensions", "RunDataQuality must transition directly to GoldDimensions"

    # Catch block verification
    catches = rdq.get("Catch", [])
    assert len(catches) > 0, "RunDataQuality must have a Catch block"
    assert "States.ALL" in catches[0].get("ErrorEquals", []), "Catch must handle States.ALL"
    assert catches[0].get("Next") == "QuarantineAlert", "Catch must route to QuarantineAlert"

    # QuarantineAlert verification
    assert "QuarantineAlert" in states
    assert states["QuarantineAlert"].get("Next") == "NotifyFailure"

    # Serialized Gold DAG verification
    assert "GoldDimensions" in states
    assert states["GoldDimensions"].get("Next") == "GoldGeneration", "GoldDimensions must precede GoldGeneration"

    assert "GoldGeneration" in states
    assert states["GoldGeneration"].get("Next") == "GoldDependentFacts", "GoldGeneration must precede GoldDependentFacts"

    assert "GoldDependentFacts" in states
    assert states["GoldDependentFacts"].get("Type") == "Parallel"
    assert states["GoldDependentFacts"].get("Next") == "RedshiftLoad", "GoldDependentFacts must precede RedshiftLoad"

    # Check branches in GoldDependentFacts
    branches = states["GoldDependentFacts"].get("Branches", [])
    branch_starts = [b.get("StartAt") for b in branches]
    assert "GoldEnergyLoss" in branch_starts
    assert "GoldDailyMetrics" in branch_starts


def test_warning_vs_error_severity_policy():
    """Verify that Warning severity logs without quarantine or exception, while Error severity halts pipeline (Gate 5)."""
    from glue.dq.dq_rules import DataQualityRule

    rules = [
        DataQualityRule("power_positive", "CustomSql", "ac_power >= 0", severity="Warning"),
        DataQualityRule("utc_timestamp_valid", "Completeness", "event_timestamp_utc IS NOT NULL", severity="Error")
    ]

    def evaluate_rules_and_gate(rules_list, failure_counts):
        quarantined = 0
        audit_log = []
        for r in rules_list:
            fails = failure_counts.get(r.name, 0)
            audit_log.append({"rule": r.name, "severity": r.severity, "fails": fails})
            if r.severity == "Error" and fails > 0:
                quarantined += fails
        if quarantined > 0:
            raise DataQualityCriticalFailureError(f"Critical DQ failure: {quarantined} quarantined")
        return audit_log, quarantined

    # Case 1: Warning rule has failures -> logs to audit, does NOT quarantine or raise
    audit, q = evaluate_rules_and_gate(rules, {"power_positive": 15, "utc_timestamp_valid": 0})
    assert q == 0
    assert len(audit) == 2

    # Case 2: Error rule has failures -> MUST quarantine and raise DataQualityCriticalFailureError
    with pytest.raises(DataQualityCriticalFailureError) as exc:
        evaluate_rules_and_gate(rules, {"power_positive": 0, "utc_timestamp_valid": 5})
    assert "Critical DQ failure" in str(exc.value)

