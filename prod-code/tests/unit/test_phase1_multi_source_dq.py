"""Phase 1 tests: Multi-source DQ gates, schema-applicable rules, and single-pass aggregation."""
import json
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import MagicMock

import pytest

from glue.dq.dq_rules import (
    DataQualityRule,
    build_single_pass_rule_specs,
    evaluate_records_single_pass,
    filter_applicable_rules,
    get_applicable_dq_rules,
    get_dq_rules,
)
from glue.dq.dq_runner import (
    DataQualityCriticalFailureError,
    evaluate_spark_dataframe_single_pass,
)


def test_multi_source_rule_catalog_covers_bronze_and_silver():
    """All four ingestion sources plus EIA retail must have explicit Bronze and Silver DQ rules."""
    for src in ("pvdaq", "nsrdb", "nasa_power", "eia", "eia_retail"):
        bronze_rules = get_dq_rules(src, "bronze")
        silver_rules = get_dq_rules(src, "silver")
        assert len(bronze_rules) >= 2, f"Missing bronze rules for {src}"
        assert len(silver_rules) >= 4, f"Missing silver rules for {src}"


def test_applicable_rules_exclude_timestamp_for_eia_monthly_grain():
    """EIA monthly tables lack event_timestamp_utc; rule selection must match EIA columns cleanly."""
    eia_cols = [
        "period", "year", "month", "state_code", "sector_id",
        "generation_thousand_mwh", "generation_mwh", "source_system",
    ]
    rules = get_applicable_dq_rules("eia", "silver", table_name="eia_generation", available_columns=eia_cols)
    names = [r.name for r in rules]
    assert "utc_timestamp_valid" not in names
    assert "eia_period_valid" in names
    assert "eia_state_code_valid" in names
    assert "eia_generation_consistent" in names


def test_bronze_pvdaq_schema_filtering_selects_matching_timestamp_column():
    """Bronze PVDAQ standardized tables have raw_timestamp instead of legacy timestamp."""
    bronze_std_cols = ["system_id", "equipment_id", "raw_timestamp", "raw_ac_power", "_source_system"]
    rules = get_dq_rules("pvdaq", "bronze", available_columns=bronze_std_cols)
    names = [r.name for r in rules]
    assert "raw_timestamp_not_null" in names
    assert "timestamp_not_null" not in names
    assert "raw_power_positive" in names
    assert "power_positive" not in names


def test_single_pass_evaluator_passes_clean_multi_source_batches():
    """Valid Silver records across PVDAQ, NSRDB, NASA POWER, EIA, and EIA retail pass in 1 aggregation pass."""
    pvdaq_rows = [{
        "site_id": "2105",
        "system_id": "2105",
        "equipment_id": "inv_1",
        "event_timestamp_utc": "2026-11-01T12:00:00Z",
        "ac_power_kw": 85.0,
        "dc_power_kw": 90.0,
        "energy_kwh": 21.25,
        "poa_irradiance_w_m2": None,
        "source_system": "pvdaq",
    }]
    nsrdb_rows = [{
        "site_id": "2105",
        "latitude": 20.88,
        "longitude": -156.34,
        "event_timestamp_utc": "2026-11-01T12:00:00Z",
        "ghi_w_m2": 720.0,
        "dni_w_m2": 580.0,
        "dhi_w_m2": 140.0,
        "source_system": "nsrdb",
    }]
    nasa_rows = [{
        "location_id": "loc_20.88_-156.34",
        "latitude": 20.88,
        "longitude": -156.34,
        "event_timestamp_utc": "2026-11-01T12:00:00Z",
        "allsky_sfc_sw_dwn_w_m2": 610.0,
        "air_temp_c": 26.5,
        "surface_pressure_hpa": 1012.0,
        "source_system": "nasa_power",
    }]
    eia_rows = [{
        "period": "2026-10",
        "year": 2026,
        "month": 10,
        "state_code": "HI",
        "generation_thousand_mwh": 12.5,
        "generation_mwh": 12500.0,
        "source_system": "eia",
    }]
    eia_retail_rows = [{
        "period": "2026-10",
        "year": 2026,
        "month": 10,
        "state_code": "HI",
        "price_cents_per_kwh": 38.4,
        "source_system": "eia_861m",
    }]

    for src, tbl, rows in [
        ("pvdaq", "pv_measurements", pvdaq_rows),
        ("nsrdb", "nsrdb_hourly", nsrdb_rows),
        ("nasa_power", "nasa_power_hourly", nasa_rows),
        ("eia", "eia_generation", eia_rows),
        ("eia_retail", "eia_retail_rates", eia_retail_rows),
    ]:
        res = evaluate_records_single_pass(rows, source=src, layer="silver", table_name=tbl)
        assert res["passed"] is True, f"{src}/{tbl} unexpectedly failed: {res}"
        assert res["agg_passes"] == 1
        assert res["quarantined_count"] == 0


def test_single_pass_evaluator_blocks_corrupt_nasa_eia_and_nsrdb_records():
    """Critical errors in NASA POWER, EIA, or NSRDB must quarantine offending records and fail gate."""
    bad_nasa = [{
        "latitude": 20.88,
        "longitude": -156.34,
        "event_timestamp_utc": "2026-11-01T12:00:00Z",
        "allsky_sfc_sw_dwn_w_m2": -999.0,  # Unsanitized sentinel leaked to Silver!
        "air_temp_c": 25.0,
        "surface_pressure_hpa": 1010.0,
        "source_system": "nasa_power",
    }]
    res_nasa = evaluate_records_single_pass(bad_nasa, source="nasa_power", layer="silver", table_name="nasa_power_hourly")
    assert res_nasa["passed"] is False
    assert "nasa_no_unsanitized_sentinels" in res_nasa["failing_error_rules"]
    assert res_nasa["quarantined_count"] == 1

    bad_eia = [{
        "period": "2026",  # Invalid YYYY-MM length
        "year": 2026,
        "month": 13,  # Invalid month
        "state_code": "HI",
        "generation_thousand_mwh": 10.0,
        "generation_mwh": 500.0,  # Mismatched unit conversion
        "source_system": "eia",
    }]
    res_eia = evaluate_records_single_pass(bad_eia, source="eia", layer="silver", table_name="eia_generation")
    assert res_eia["passed"] is False
    assert set(res_eia["failing_error_rules"]) == {"eia_period_valid", "eia_generation_consistent"}
    assert res_eia["quarantined_count"] == 1
    assert "eia_period_valid" in res_eia["quarantined_rows"][0]["quarantine_reason"]
    assert "eia_generation_consistent" in res_eia["quarantined_rows"][0]["quarantine_reason"]

    bad_nsrdb = [{
        "latitude": 120.0,  # Out of WGS84 latitude range
        "longitude": -156.34,
        "event_timestamp_utc": "2026-11-01T12:00:00Z",
        "ghi_w_m2": -10.0,
        "dni_w_m2": 0.0,
        "dhi_w_m2": 0.0,
        "source_system": "nsrdb",
    }]
    res_nsrdb = evaluate_records_single_pass(bad_nsrdb, source="nsrdb", layer="silver", table_name="nsrdb_hourly")
    assert res_nsrdb["passed"] is False
    assert set(res_nsrdb["failing_error_rules"]) == {"nsrdb_lat_lon_valid", "nsrdb_ghi_physical_bounds"}


def test_single_pass_warning_only_and_empty_dataset_behavior():
    """Warning-only violations must be audited without blocking, and empty datasets must not fail."""
    warn_pvdaq = [{
        "site_id": "2105",
        "event_timestamp_utc": "2026-11-01T12:00:00Z",
        "ac_power_kw": 80.0,
        "dc_power_kw": 84.0,
        "energy_kwh": 20.0,
        "poa_irradiance_w_m2": 1650.0,  # Warning rule only
        "source_system": "pvdaq",
    }]
    res_warn = evaluate_records_single_pass(warn_pvdaq, source="pvdaq", layer="silver", table_name="pv_measurements")
    assert res_warn["passed"] is True
    assert res_warn["quarantined_count"] == 0
    poa_metric = [r for r in res_warn["rule_results"] if r["rule_name"] == "pvdaq_poa_irradiance_bounds"][0]
    assert poa_metric["fail_count"] == 1

    res_empty = evaluate_records_single_pass([], source="eia", layer="silver", table_name="eia_generation")
    assert res_empty["passed"] is True
    assert res_empty["total_records"] == 0
    assert res_empty["quarantined_count"] == 0


def test_spark_runner_uses_single_agg_call_not_per_rule_counts():
    """Verify dq_runner evaluates N rules via 1 df.agg() call and 0 per-rule df.count() calls."""
    rules = get_dq_rules("nasa_power", "silver", table_name="nasa_power_hourly")
    assert len(rules) == 5

    agg_dict = {"__total_records": 100}
    for idx, _ in enumerate(rules):
        agg_dict[f"__pass_{idx}"] = 100
        agg_dict[f"__fail_{idx}"] = 0
    # Trigger failure on index 3 (nasa_no_unsanitized_sentinels)
    agg_dict["__pass_3"] = 98
    agg_dict["__fail_3"] = 2

    mock_row = MagicMock()
    mock_row.asDict.return_value = agg_dict

    mock_agg_df = MagicMock()
    mock_agg_df.collect.return_value = [mock_row]

    mock_df = MagicMock()
    mock_df.agg.return_value = mock_agg_df
    mock_df.withColumn.return_value = mock_df
    mock_df.filter.return_value = mock_df

    mock_res_df = MagicMock()
    mock_spark = MagicMock()
    mock_spark.createDataFrame.return_value = mock_res_df

    mock_audit = MagicMock()

    # Fake PySpark F module that records expression chain without requiring JVM
    class _Col:
        def __init__(self, expr_str):
            self.expr_str = expr_str
        def cast(self, _t):
            return self
        def __invert__(self):
            return _Col(f"NOT({self.expr_str})")
        def __gt__(self, other):
            return _Col(f"({self.expr_str} > {other})")
        def alias(self, name):
            return f"{self.expr_str} AS {name}"

    class _WhenExpr:
        def __init__(self, cond, val):
            self.s = f"WHEN({cond},{val})"
        def otherwise(self, val):
            return _Col(f"{self.s} ELSE {val}")

    fake_f = SimpleNamespace(
        lit=lambda v: _Col(f"LIT({v})"),
        count=lambda c: _Col(f"COUNT({c})"),
        expr=lambda e: _Col(f"EXPR({e})"),
        coalesce=lambda *args: _Col(f"COALESCE({len(args)})"),
        when=lambda cond, val: _WhenExpr(cond, val),
        sum=lambda c: _Col(f"SUM({c})"),
        col=lambda name: _Col(f"COL({name})"),
        concat_ws=lambda sep, *args: _Col(f"CONCAT_WS({len(args)})"),
        length=lambda c: _Col(f"LEN({c})"),
        current_timestamp=lambda: _Col("NOW()"),
    )

    out = evaluate_spark_dataframe_single_pass(
        spark=mock_spark,
        df=mock_df,
        rules=rules,
        run_id="run_test",
        run_date="2026-11-01",
        source="nasa_power",
        layer="silver",
        table_name="nasa_power_hourly",
        dq_results_path="s3://bkt/audit/dq_results/",
        quarantine_path="s3://bkt/quarantine/nasa_power/",
        audit=mock_audit,
        build_specs_fn=build_single_pass_rule_specs,
        f_module=fake_f,
    )

    assert mock_df.agg.call_count == 1
    assert mock_df.count.call_count == 0
    assert out["total_records"] == 100
    assert out["total_quarantined"] == 2
    assert out["passed"] is False
    mock_audit.update_metrics.assert_any_call(records_read=100)
    mock_audit.update_metrics.assert_any_call(records_quarantined=2)


def test_step_functions_wire_multi_source_dq_gates_before_gold():
    """ASL JSON and Terraform state machines must evaluate NSRDB, NASA, EIA, and PVDAQ DQ before Gold."""
    expected_multi_branches = {
        "DQSilverNSRDB",
        "DQSilverNASAPower",
        "DQSilverEIAGeneration",
        "DQSilverEIARetail",
    }

    asl = json.loads(Path("orchestration/step_functions/solar_fleet_pipeline.asl.json").read_text(encoding="utf-8"))
    assert asl["States"]["SilverEnrich"]["Next"] == "RunMultiSourceDataQuality"
    multi_dq = asl["States"]["RunMultiSourceDataQuality"]
    assert multi_dq["Type"] == "Parallel"
    assert multi_dq["Next"] == "RunDataQuality"
    assert multi_dq["Catch"][0]["Next"] == "QuarantineAlert"
    assert expected_multi_branches.issubset({b["StartAt"] for b in multi_dq["Branches"]})

    pvdaq_dq = asl["States"]["RunDataQuality"]
    assert pvdaq_dq["Type"] == "Task"
    assert pvdaq_dq["Next"] == "GoldDimensions"
    assert pvdaq_dq["Parameters"]["Arguments"]["--source"] == "pvdaq"

    for tf_path in [
        Path("infra/terraform/prod/step_functions.tf"),
        Path("infra/terraform/modules/step_functions/main.tf"),
    ]:
        tf_text = tf_path.read_text(encoding="utf-8")
        assert "RunMultiSourceDataQuality" in tf_text
        for branch_name in expected_multi_branches:
            assert branch_name in tf_text, f"{branch_name} missing from {tf_path}"


def _parse_prod_pipeline_hcl_definition() -> dict:
    """Parse definition = jsonencode({...}) from infra/terraform/prod/step_functions.tf into Python dict."""
    import re

    tf_text = Path("infra/terraform/prod/step_functions.tf").read_text(encoding="utf-8")
    marker = "definition = jsonencode("
    start = tf_text.index(marker) + len(marker)
    depth = 0
    in_str = False
    escape = False
    end = start
    for idx in range(start, len(tf_text)):
        ch = tf_text[idx]
        if in_str:
            if escape:
                escape = False
            elif ch == "\\":
                escape = True
            elif ch == '"':
                in_str = False
        else:
            if ch == '"':
                in_str = True
            elif ch == "{":
                depth += 1
            elif ch == "}":
                depth -= 1
                if depth == 0:
                    end = idx + 1
                    break

    raw_hcl = tf_text[start:end]
    # Strip # line comments outside double-quoted strings
    cleaned_lines = []
    for line in raw_hcl.splitlines():
        out = []
        in_q = False
        esc = False
        for c in line:
            if in_q:
                out.append(c)
                if esc:
                    esc = False
                elif c == "\\":
                    esc = True
                elif c == '"':
                    in_q = False
            else:
                if c == '"':
                    in_q = True
                    out.append(c)
                elif c == "#":
                    break
                else:
                    out.append(c)
        cleaned_lines.append("".join(out))

    body = "\n".join(cleaned_lines)
    # Quote bare HCL keys and replace unquoted TF references with string placeholders
    body = re.sub(r'(?m)^(\s*)([A-Za-z_][A-Za-z0-9_]*)\s*=', r'\1"\2":', body)
    body = re.sub(r'(?m)^(\s*"[^"]+")\s*=', r'\1:', body)
    body = re.sub(r':\s*(aws_[A-Za-z0-9_.]+|var\.[A-Za-z0-9_]+)(\s*[,\n}])', r': "\1"\2', body)
    body = re.sub(r',(\s*[}\]])', r'\1', body)
    return json.loads(body)


def test_prod_sfn_serialized_dq_chain_notifications_and_redshift_bypass():
    """Verify PROD SFN serializes the 4 DQ tasks without clobbering I/O, preserves downstream/Redshift bypass, and distinguishes technical vs quarantine alerts."""
    import fnmatch

    defn = _parse_prod_pipeline_hcl_definition()
    states = defn["States"]

    # 1. All 4 multi-source DQ tasks execute sequentially with exact args & preserved I/O paths
    assert states["SilverEnrich"]["Next"] == "RunMultiSourceDataQuality"
    multi_dq = states["RunMultiSourceDataQuality"]
    assert multi_dq["Type"] == "Parallel"
    assert multi_dq["ResultPath"] == "$.multi_source_dq_result"
    assert multi_dq["Next"] == "RunDataQuality"
    assert multi_dq["Catch"][0]["ResultPath"] == "$.error"
    assert multi_dq["Catch"][0]["Next"] == "ClassifyDQFailure"

    branches = multi_dq["Branches"]
    assert len(branches) == 1, "Multi-source DQ must run in a single serialized branch to prevent Delta concurrency collisions"
    seq_branch = branches[0]
    assert seq_branch["StartAt"] == "DQSilverNSRDB"
    seq_states = seq_branch["States"]

    expected_chain = [
        ("DQSilverNSRDB", "nsrdb", "nsrdb_hourly", "$.dq_nsrdb_result", "DQSilverNASAPower"),
        ("DQSilverNASAPower", "nasa_power", "nasa_power_hourly", "$.dq_nasa_power_result", "DQSilverEIAGeneration"),
        ("DQSilverEIAGeneration", "eia", "eia_generation", "$.dq_eia_generation_result", "DQSilverEIARetail"),
        ("DQSilverEIARetail", "eia_retail", "eia_retail_rates", "$.dq_eia_retail_result", None),
    ]
    for state_name, src, tbl, res_path, next_state in expected_chain:
        st = seq_states[state_name]
        assert st["Type"] == "Task"
        assert st["ResultPath"] == res_path, f"{state_name} must isolate its output so $.run_date/$.execution_mode remain intact"
        args = st["Parameters"]["Arguments"]
        assert args["--source"] == src
        assert args["--layer"] == "silver"
        assert args["--table_name"] == tbl
        assert args["--run_date.$"] == "$.run_date"
        assert args["--execution_mode.$"] == "$.execution_mode"
        if next_state:
            assert st["Next"] == next_state
        else:
            assert st["End"] is True

    # Glue MaxConcurrentRuns must NOT be lowered to 1 as a substitute
    glue_tf = Path("infra/terraform/prod/glue.tf").read_text(encoding="utf-8")
    assert "max_concurrent_runs = 5" in glue_tf

    # 2. Existing pv_measurements DQ and Gold transitions remain intact
    rdq = states["RunDataQuality"]
    assert rdq["Next"] == "GoldDimensions"
    assert rdq["ResultPath"] == "$.dq_result"
    assert rdq["Parameters"]["Arguments"]["--source"] == "pvdaq"
    assert rdq["Parameters"]["Arguments"]["--table_name"] == "pv_measurements"
    assert rdq["Catch"][0]["Next"] == "ClassifyDQFailure"
    assert states["GoldDimensions"]["Next"] == "GoldGeneration"
    assert states["GoldGeneration"]["Next"] == "GoldDependentFacts"
    assert states["GoldDependentFacts"]["Next"] in ("RedshiftLoad", "NotifySuccess")
    if states["GoldDependentFacts"]["Next"] == "RedshiftLoad":
        assert states["RedshiftLoad"]["Next"] == "PostValidation"
        assert states["PostValidation"]["Type"] == "Choice"

    # 3. Error classification & notification wording distinguish technical DQ errors from real quarantine failures
    router = states["ClassifyDQFailure"]
    assert router["Type"] == "Choice"

    def _route_error(err_obj):
        cause = err_obj.get("Cause") if isinstance(err_obj, dict) else None
        for rule in router["Choices"]:
            if rule.get("IsPresent") is False and "Cause" not in err_obj:
                return rule["Next"]
            if rule.get("IsString") is False and not isinstance(cause, str):
                return rule["Next"]
            if "StringMatches" in rule and isinstance(cause, str) and fnmatch.fnmatchcase(cause, rule["StringMatches"]):
                return rule["Next"]
        return router["Default"]

    assert _route_error({"Error": "States.TaskFailed", "Cause": '{"ErrorMessage":"MetadataChangedException: concurrent update"}'}) == "DQTechnicalFailureAlert"
    assert _route_error({"Error": "States.Timeout"}) == "DQTechnicalFailureAlert"
    assert _route_error({"Error": "States.TaskFailed", "Cause": '{"ErrorMessage":"DataQualityCriticalFailureError: Data Quality Gate Failed on pvdaq/pv_measurements"}'}) == "QuarantineAlert"

    tech_alert = states["DQTechnicalFailureAlert"]
    assert "Technical Error" in tech_alert["Parameters"]["Subject"]
    assert "No DQ rule threshold violation or record quarantine" in tech_alert["Parameters"]["Message.$"]
    assert "$.error" in tech_alert["Parameters"]["Message.$"]
    assert tech_alert["Next"] == "PipelineFailure"

    q_alert = states["QuarantineAlert"]
    assert "Quarantined" in q_alert["Parameters"]["Subject"]
    assert "quarantined" in q_alert["Parameters"]["Message.$"].lower()
    assert q_alert["Next"] == "PipelineFailure"

    # 4. Redshift configuration verification
    if "RedshiftLoad" in states:
        rs_load = states["RedshiftLoad"]
        assert rs_load["Type"] == "Task"
        assert rs_load["Parameters"]["JobName"] == "${var.project_name}-12_publish_redshift-${var.environment}"
        assert rs_load["Parameters"]["Arguments"]["--redshift_database"] == "solar_fleet_${var.environment}"
        assert rs_load["Next"] == "PostValidation"
        assert "Redshift Validation SUCCEEDED" in states["NotifySuccess"]["Parameters"]["Subject"]
    else:
        assert "PostValidation" not in states
        assert "Redshift Bypassed" in states["NotifySuccess"]["Parameters"]["Subject"]
        assert "disabled/bypassed" in states["NotifySuccess"]["Parameters"]["Message.$"]


