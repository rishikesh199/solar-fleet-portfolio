"""Phase 3 tests: Step Functions Retry/Catch, SNS failure alerts, and EventBridge execution monitoring."""
import json
from pathlib import Path

import pytest


EXPECTED_CATCH_STATES_PROD = [
    "ValidateConfig",
    "APIIngestion",
    "BronzeProcessing",
    "SilverStandardize",
    "SilverDeduplicate",
    "SilverEnrich",
    "GoldDimensions",
    "GoldGeneration",
    "GoldDependentFacts",
    "RedshiftLoad",
]


def test_asl_pipeline_has_retry_and_catch_on_all_processing_stages():
    """Every stage in ASL JSON must retry transient errors or catch States.ALL into failure alerts."""
    asl = json.loads(Path("orchestration/step_functions/solar_fleet_pipeline.asl.json").read_text(encoding="utf-8"))
    states = asl["States"]

    for state_name in [
        "ParallelIngestion",
        "ParallelBronzeProcessing",
        "SilverStandardize",
        "SilverDeduplicate",
        "SilverEnrich",
        "GoldDimensions",
        "GoldGeneration",
        "GoldDependentFacts",
        "RedshiftLoad",
    ]:
        catch_rules = states[state_name].get("Catch", [])
        assert catch_rules, f"{state_name} missing Catch block"
        assert any(
            "States.ALL" in c.get("ErrorEquals", []) and c.get("Next") == "FailureAlert"
            for c in catch_rules
        ), f"{state_name} must route Catch States.ALL to FailureAlert"

    for dq_state in ("RunMultiSourceDataQuality", "RunDataQuality"):
        assert any(
            c.get("Next") == "QuarantineAlert" for c in states[dq_state].get("Catch", [])
        )

    for task_name in (
        "SilverStandardize",
        "SilverDeduplicate",
        "SilverEnrich",
        "GoldDimensions",
        "GoldGeneration",
        "RedshiftLoad",
    ):
        assert states[task_name].get("Retry"), f"{task_name} missing transient Retry policy"

    for branch in states["ParallelBronzeProcessing"]["Branches"]:
        b_state = next(iter(branch["States"].values()))
        assert b_state.get("Retry"), f"Bronze branch {branch['StartAt']} missing Retry"

    for branch in states["GoldDependentFacts"]["Branches"]:
        b_state = next(iter(branch["States"].values()))
        assert b_state.get("Retry"), f"Gold branch {branch['StartAt']} missing Retry"


def test_prod_and_module_step_functions_tf_wire_retry_catch_and_failure_alerts():
    """Terraform Step Functions definitions must route stage failures via FailureAlert SNS -> PipelineFailure."""
    for tf_path in [
        Path("infra/terraform/prod/step_functions.tf"),
        Path("infra/terraform/modules/step_functions/main.tf"),
    ]:
        txt = tf_path.read_text(encoding="utf-8")
        assert "FailureAlert" in txt
        assert "PipelineFailure" in txt
        assert 'Next        = "FailureAlert"' in txt
        assert 'Glue.ConcurrentRunsExceededException' in txt
        for state_name in EXPECTED_CATCH_STATES_PROD:
            if state_name == "ValidateConfig" and "modules" in str(tf_path):
                continue
            assert f"{state_name} =" in txt, f"{state_name} missing from {tf_path}"


def test_eventbridge_execution_level_monitoring_and_sns_kms_permissions():
    """EventBridge rule must catch FAILED/TIMED_OUT/ABORTED Step Functions executions with SNS + KMS permissions."""
    eb_tf = Path("infra/terraform/prod/eventbridge.tf").read_text(encoding="utf-8")
    assert "sfn_execution_failure" in eb_tf
    assert '"aws.states"' in eb_tf
    assert '"Step Functions Execution Status Change"' in eb_tf
    assert '"FAILED"' in eb_tf
    assert '"TIMED_OUT"' in eb_tf
    assert '"ABORTED"' in eb_tf
    assert "aws_sfn_state_machine.pipeline.arn" in eb_tf
    assert "aws_sfn_state_machine.annual_nsrdb.arn" in eb_tf
    assert "aws_sns_topic.alerts.arn" in eb_tf
    assert "aws_sqs_queue.eventbridge_dlq.arn" in eb_tf

    sns_tf = Path("infra/terraform/prod/sns.tf").read_text(encoding="utf-8")
    assert "aws_sns_topic_policy" in sns_tf
    assert '"events.amazonaws.com"' in sns_tf
    assert '"cloudwatch.amazonaws.com"' in sns_tf
    assert '"aws:SourceAccount"' in sns_tf

    kms_tf = Path("infra/terraform/prod/kms.tf").read_text(encoding="utf-8")
    assert "AllowEventBridgeAndCloudWatchSNS" in kms_tf
    assert '"events.amazonaws.com"' in kms_tf
    assert "kms:GenerateDataKey*" in kms_tf
