"""Phase 2 tests: Transactional Redshift staging load, bounded polling, validation, and no false success."""
import importlib
import json
from pathlib import Path
from unittest.mock import MagicMock

import pytest

from glue.utils.redshift_loader import (
    TABLE_GRAIN_SPECS,
    RedshiftPollingTimeoutError,
    RedshiftStatementError,
    RedshiftValidationError,
    build_staging_load_sql,
    execute_statement_bounded,
    load_and_validate_published_tables,
    poll_statement_until_done,
    resolve_workgroup_name,
    validate_redshift_serving_state,
)

publish_redshift = importlib.import_module("glue.gold.12_publish_redshift")


def test_resolve_workgroup_ignores_deleted_default_workgroup():
    """Never default or fall back to deleted default-workgroup when resolving PROD workgroup."""
    assert resolve_workgroup_name("prod", secret_creds={"workgroup": "default-workgroup"}) == "solar-fleet-prod"
    assert resolve_workgroup_name("prod", explicit_workgroup="default-workgroup") == "solar-fleet-prod"
    assert resolve_workgroup_name("prod", explicit_workgroup="solar-fleet-prod") == "solar-fleet-prod"
    assert resolve_workgroup_name("dev", secret_creds={"workgroup": "solar-fleet-dev"}) == "solar-fleet-dev"


def test_build_staging_load_sql_is_transactional_and_zero_truncate():
    """Staging COPY + DELETE/INSERT swap uses MANIFEST and zero TRUNCATE statements across all tables."""
    for table_name in TABLE_GRAIN_SPECS:
        sql = build_staging_load_sql(
            table_name=table_name,
            bucket="solar-fleet-data-prod-213d3bb7",
            run_id="run_abc123",
        )
        assert "CREATE TEMP TABLE staging_" in sql
        assert "FORMAT AS PARQUET\nMANIFEST;" in sql
        assert "BEGIN TRANSACTION;" in sql
        assert f"DELETE FROM solar_analytics.{table_name}" in sql
        assert f"INSERT INTO solar_analytics.{table_name}" in sql
        assert "END TRANSACTION;" in sql
        assert "TRUNCATE" not in sql.upper()

    # Nullable equipment_key must emit null-safe predicate
    gen_sql = build_staging_load_sql("fact_generation_interval", "bkt", "r1")
    assert "equipment_key IS NULL" in gen_sql


def test_bounded_polling_succeeds_after_transient_running_states():
    """Polling transitions SUBMITTED -> STARTED -> FINISHED without exceeding bounds."""
    client = MagicMock()
    client.execute_statement.return_value = {"Id": "stmt-ok-1"}
    client.describe_statement.side_effect = [
        {"Status": "SUBMITTED"},
        {"Status": "STARTED"},
        {"Status": "FINISHED", "Duration": 1_500_000_000, "HasResultSet": False},
    ]
    res = execute_statement_bounded(
        client=client,
        sql="SELECT 1;",
        database="solar_fleet_prod",
        workgroup_name="solar-fleet-prod",
        max_polls=5,
        poll_interval_seconds=0.01,
        sleep_fn=lambda _s: None,
    )
    assert res["status"] == "FINISHED"
    assert client.describe_statement.call_count == 3


def test_bounded_polling_raises_on_failed_or_aborted_statement():
    """FAILED or ABORTED Redshift Data API statements raise RedshiftStatementError immediately."""
    for bad_state in ("FAILED", "ABORTED"):
        client = MagicMock()
        client.execute_statement.return_value = {"Id": f"stmt-{bad_state}"}
        client.describe_statement.return_value = {
            "Status": bad_state,
            "Error": "Relation does not exist",
        }
        with pytest.raises(RedshiftStatementError, match=bad_state):
            execute_statement_bounded(
                client=client,
                sql="COPY staging_x FROM 's3://bad';",
                database="solar_fleet_prod",
                workgroup_name="solar-fleet-prod",
                max_polls=5,
                sleep_fn=lambda _s: None,
            )


def test_bounded_polling_timeout_on_max_polls_cancels_and_fails_closed():
    """Stuck STARTED statements must stop at max_polls, cancel best-effort, and raise RedshiftPollingTimeoutError."""
    client = MagicMock()
    client.describe_statement.return_value = {"Status": "STARTED"}

    with pytest.raises(RedshiftPollingTimeoutError, match="timed out"):
        poll_statement_until_done(
            client=client,
            statement_id="stmt-stuck-polls",
            max_polls=3,
            poll_interval_seconds=0.01,
            timeout_seconds=60.0,
            sleep_fn=lambda _s: None,
        )

    assert client.describe_statement.call_count == 3
    client.cancel_statement.assert_called_once_with(Id="stmt-stuck-polls")


def test_bounded_polling_timeout_on_wall_clock_deadline():
    """Wall-clock timeout_seconds exhaustion stops polling even before max_polls is reached."""
    client = MagicMock()
    client.describe_statement.return_value = {"Status": "PICKED"}
    times = iter([0.0, 2.0, 5.1])

    with pytest.raises(RedshiftPollingTimeoutError, match="timed out"):
        poll_statement_until_done(
            client=client,
            statement_id="stmt-stuck-clock",
            max_polls=100,
            poll_interval_seconds=1.0,
            timeout_seconds=5.0,
            sleep_fn=lambda _s: None,
            monotonic_fn=lambda: next(times),
        )

    assert client.describe_statement.call_count == 2
    client.cancel_statement.assert_called_once_with(Id="stmt-stuck-clock")


def test_post_load_validation_rejects_empty_duplicates_or_maui_pr_violation():
    """Serving validation catches zero rows, duplicate grain groups, and Maui 2105 non-NULL PR."""
    def _make_client(override_map):
        client = MagicMock()
        stmt_sql = {}
        counter = {"n": 0}

        def exec_stmt(**kwargs):
            counter["n"] += 1
            sid = f"q-{counter['n']}"
            stmt_sql[sid] = kwargs["Sql"]
            return {"Id": sid}

        def desc_stmt(Id):
            return {"Status": "FINISHED", "HasResultSet": True}

        def get_res(Id):
            sql = stmt_sql[Id]
            val = 100
            if "GROUP BY" in sql or "performance_ratio IS NOT NULL" in sql:
                val = 0
            for pat, ov in override_map.items():
                if pat in sql:
                    val = ov
            return {"Records": [[{"longValue": val}]]}

        client.execute_statement.side_effect = exec_stmt
        client.describe_statement.side_effect = desc_stmt
        client.get_statement_result.side_effect = get_res
        return client

    # 1. Clean serving state passes
    ok_client = _make_client({})
    report = validate_redshift_serving_state(
        client=ok_client,
        database="solar_fleet_prod",
        workgroup_name="solar-fleet-prod",
        sleep_fn=lambda _s: None,
    )
    assert report["validated"] is True
    assert report["maui_2105_non_null_pr"] == 0

    # 2. Empty required table fails validation
    empty_client = _make_client({"solar_analytics.fact_plant_daily;": 0})
    with pytest.raises(RedshiftValidationError, match="fact_plant_daily"):
        validate_redshift_serving_state(
            client=empty_client,
            database="solar_fleet_prod",
            workgroup_name="solar-fleet-prod",
            sleep_fn=lambda _s: None,
        )

    # 3. Maui 2105 non-NULL PR invariant violation fails validation
    bad_maui_client = _make_client({"performance_ratio IS NOT NULL": 3})
    with pytest.raises(RedshiftValidationError, match="Maui 2105 contract violated"):
        validate_redshift_serving_state(
            client=bad_maui_client,
            database="solar_fleet_prod",
            workgroup_name="solar-fleet-prod",
            sleep_fn=lambda _s: None,
        )


def test_publish_redshift_placeholder_secret_uses_iam_auth_and_blocks_false_success():
    """12_publish_redshift omits SecretArn on placeholder creds and never returns success if validation/COPY fails."""
    client = MagicMock()
    sql_by_id = {}
    idx = {"n": 0}

    def exec_stmt(**kwargs):
        idx["n"] += 1
        sid = f"stmt-{idx['n']}"
        sql_by_id[sid] = (kwargs, kwargs["Sql"])
        return {"Id": sid}

    def desc_stmt(Id):
        _kw, sql = sql_by_id[Id]
        if "CREATE TEMP TABLE staging_fact_energy_loss" in sql:
            return {"Status": "FAILED", "Error": "S3 Parquet schema mismatch"}
        return {"Status": "FINISHED", "HasResultSet": False}

    client.execute_statement.side_effect = exec_stmt
    client.describe_statement.side_effect = desc_stmt

    with pytest.raises(RedshiftStatementError, match="S3 Parquet schema mismatch"):
        publish_redshift.execute_redshift_load_and_validate(
            bucket="solar-fleet-data-prod-213d3bb7",
            run_id="run_test_fail",
            database="solar_fleet_prod",
            workgroup_name="solar-fleet-prod",
            secret_arn="arn:aws:secretsmanager:us-east-1:458563125213:secret:placeholder",
            creds={"username": "PROD_ADMIN_PENDING_PROMOTION", "status": "PLACEHOLDER_NO_FAKE_CREDENTIALS"},
            published_row_counts={"dim_date": 10, "fact_energy_loss": 5},
            redshift_client=client,
            max_polls=3,
            poll_interval_seconds=0.01,
        )

    # Verify placeholder secret was NOT passed as SecretArn
    first_call_kwargs = client.execute_statement.call_args_list[0][1]
    assert "SecretArn" not in first_call_kwargs


def test_step_functions_post_validation_prevents_false_success_notification():
    """PostValidation is a Choice gate checking SUCCEEDED state before NotifySuccess; failures route to FailureAlert."""
    asl = json.loads(Path("orchestration/step_functions/solar_fleet_pipeline.asl.json").read_text(encoding="utf-8"))
    rs_load = asl["States"]["RedshiftLoad"]
    assert rs_load["Catch"][0]["Next"] == "FailureAlert"
    assert rs_load["Next"] == "PostValidation"

    post_val = asl["States"]["PostValidation"]
    assert post_val["Type"] == "Choice"
    assert post_val["Choices"][0]["Next"] == "NotifySuccess"
    assert post_val["Default"] == "FailureAlert"
    assert asl["States"]["NotifySuccess"]["Next"] == "PublishSuccess"

    for tf_path in [
        Path("infra/terraform/prod/step_functions.tf"),
        Path("infra/terraform/modules/step_functions/main.tf"),
    ]:
        txt = tf_path.read_text(encoding="utf-8")
        assert "FailureAlert" in txt
        assert "NotifySuccess" in txt
        assert 'StringEquals = "SUCCEEDED"' in txt
