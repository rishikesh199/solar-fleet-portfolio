"""
Unit Tests for Benchmark Scale Strategy and Synthetic Data Generation
Enterprise Solar Fleet Data Platform

Covers:
1. Target record volume calculation for 10 GB, 100 GB, and 1 TB.
2. 4-source workload allocation (70% PVDAQ, 20% NSRDB, 8% NASA, 2% EIA).
3. Explicit metadata labeling (is_synthetic=True, benchmark_run_id).
4. Deterministic seed reproducibility.
5. S3 run ID path isolation (base, input, bronze, silver, gold, output).
6. Physical semantics & sensor nullity contracts (DC power NULL, non-negative irradiance, nighttime 0).
7. Strict sequential stage progression (1 -> 2 -> 3) and failure halt.
8. Consolidated 3-stage budget cap ($54.00) enforcement.
9. Baseline dev table preservation and idempotency.
"""

import pytest
from glue.benchmarks.synthetic_scale_generator import (
    calculate_rows_for_target_gb,
    get_stage_distribution,
    generate_synthetic_pvdaq_record,
    generate_synthetic_nsrdb_record,
    generate_synthetic_nasa_record,
    generate_synthetic_eia_record,
)
from glue.benchmarks.benchmark_stage_orchestrator import (
    THREE_STAGE_TARGETS,
    get_3stage_budget_summary,
    BenchmarkExecutionManager,
)


# ==============================================================================
# 1. DATA GENERATION SIZE & DISTRIBUTION TESTS
# ==============================================================================

def test_row_calculation_exactness():
    """Verify exact record calculation for target decimal gigabytes at 120 bytes/row."""
    # 10 GB = 10,000,000,000 bytes // 120 = 83,333,333 rows
    rows_10gb = calculate_rows_for_target_gb(10.0, 120)
    assert rows_10gb == 83_333_333

    # 100 GB = 100,000,000,000 bytes // 120 = 833,333,333 rows
    rows_100gb = calculate_rows_for_target_gb(100.0, 120)
    assert rows_100gb == 833_333_333

    # 1 TB (1000 GB) = 1,000,000,000,000 bytes // 120 = 8,333,333,333 rows
    rows_1tb = calculate_rows_for_target_gb(1000.0, 120)
    assert rows_1tb == 8_333_333_333


def test_workload_distribution_proportions():
    """Verify 4-source distribution conforms to 70% PVDAQ, 20% NSRDB, 8% NASA, 2% EIA."""
    dist_10gb = get_stage_distribution(10.0)
    total = dist_10gb["total_rows"]
    
    assert dist_10gb["target_decimal_bytes"] == 10_000_000_000
    assert dist_10gb["pvdaq_rows"] == int(total * 0.70)
    assert dist_10gb["nsrdb_rows"] == int(total * 0.20)
    assert dist_10gb["nasa_rows"] == int(total * 0.08)
    assert abs(dist_10gb["eia_rows"] - int(total * 0.02)) <= 2

    # Sum of source rows equals total rows exactly
    sum_rows = (
        dist_10gb["pvdaq_rows"] +
        dist_10gb["nsrdb_rows"] +
        dist_10gb["nasa_rows"] +
        dist_10gb["eia_rows"]
    )
    assert sum_rows == total


# ==============================================================================
# 2. METADATA & PHYSICAL CONTRACT SEMANTICS TESTS
# ==============================================================================

def test_pvdaq_synthetic_contract_and_sensor_nullity():
    """
    Verify PVDAQ synthetic records:
    - carry is_synthetic = True
    - contain correct benchmark_run_id
    - maintain raw_dc_power = None (unmonitored sensor contract)
    - have 0.0 AC power and POA irradiance at night, and positive values during day
    """
    run_id = "test_run_alpha"
    # Daylight row (interval 40 = 10:00 AM)
    row_day = generate_synthetic_pvdaq_record(row_id=40, run_id=run_id, seed=100)
    assert row_day["is_synthetic"] is True
    assert row_day["benchmark_run_id"] == run_id
    assert row_day["raw_dc_power"] is None  # Must remain NULL for unmonitored sensors
    assert row_day["raw_ac_power"] > 0.0
    assert row_day["raw_poa_irradiance"] > 0.0
    assert row_day["site_id"] in ["10", "1202", "1275", "2105"] or row_day["site_id"].startswith("SYN_SITE_")
    assert row_day["equipment_id"].startswith("INV_")

    # Night row (interval 8 = 02:00 AM)
    row_night = generate_synthetic_pvdaq_record(row_id=8, run_id=run_id, seed=100)
    assert row_night["is_synthetic"] is True
    assert row_night["benchmark_run_id"] == run_id
    assert row_night["raw_dc_power"] is None
    assert row_night["raw_ac_power"] == 0.0
    assert row_night["raw_poa_irradiance"] == 0.0


def test_nsrdb_synthetic_contract_and_irradiance_invariants():
    """Verify NSRDB records have non-negative irradiance and is_synthetic=True."""
    run_id = "test_run_beta"
    # Daylight hour (12:00 PM: hour_idx = 12 -> row_id = 12 * 4 = 48)
    row_day = generate_synthetic_nsrdb_record(row_id=48, run_id=run_id, seed=200)
    assert row_day["is_synthetic"] is True
    assert row_day["benchmark_run_id"] == run_id
    assert row_day["ghi"] > 0.0
    assert row_day["dni"] > 0.0
    assert row_day["dhi"] > 0.0

    # Night hour (01:00 AM: hour_idx = 1 -> row_id = 1 * 4 = 4)
    row_night = generate_synthetic_nsrdb_record(row_id=4, run_id=run_id, seed=200)
    assert row_night["is_synthetic"] is True
    assert row_night["ghi"] == 0.0
    assert row_night["dni"] == 0.0
    assert row_night["dhi"] == 0.0


def test_nasa_and_eia_synthetic_contracts():
    """Verify NASA and EIA synthetic records conform to contract fields."""
    run_id = "test_run_gamma"
    nasa_row = generate_synthetic_nasa_record(row_id=12, run_id=run_id, seed=300)
    assert nasa_row["is_synthetic"] is True
    assert nasa_row["benchmark_run_id"] == run_id
    assert nasa_row["source_system"] == "nasa_power"
    assert nasa_row["t2m"] > 0.0

    eia_row = generate_synthetic_eia_record(row_id=0, run_id=run_id, seed=400)
    assert eia_row["is_synthetic"] is True
    assert eia_row["benchmark_run_id"] == run_id
    assert eia_row["source_system"] == "eia"
    assert eia_row["fueltypeid"] == "SUN"
    assert eia_row["generation"] > 0.0


def test_deterministic_seed_reproducibility():
    """Verify repeated generation with the same seed produces identical results."""
    rec_a = generate_synthetic_pvdaq_record(row_id=50, run_id="run_fixed", seed=999)
    rec_b = generate_synthetic_pvdaq_record(row_id=50, run_id="run_fixed", seed=999)
    assert rec_a == rec_b

    # Different seeds produce different stochastic values
    rec_c = generate_synthetic_pvdaq_record(row_id=50, run_id="run_fixed", seed=123)
    assert rec_a["raw_ac_power"] != rec_c["raw_ac_power"]


# ==============================================================================
# 3. S3 PATH ISOLATION & BASELINE PRESERVATION
# ==============================================================================

def test_s3_path_isolation_by_run_id():
    """Verify benchmark S3 paths are strictly isolated under scale-tests/run_<id>/."""
    mgr = BenchmarkExecutionManager(bucket_name="solar-fleet-data-dev-dce2bda6")
    run_id = "test_20261030_001"
    prefixes = mgr.get_run_prefixes(run_id)

    expected_base = f"s3://solar-fleet-data-dev-dce2bda6/scale-tests/run_{run_id}/"
    assert prefixes["base"] == expected_base
    assert prefixes["input"] == f"{expected_base}input/"
    assert prefixes["bronze"] == f"{expected_base}bronze/"
    assert prefixes["silver"] == f"{expected_base}silver/"
    assert prefixes["gold"] == f"{expected_base}gold/"
    assert prefixes["output"] == f"{expected_base}output/"

    # Verify no benchmark prefix collides with canonical DEV lakehouse prefixes
    canonical_prefixes = [
        "s3://solar-fleet-data-dev-dce2bda6/raw/",
        "s3://solar-fleet-data-dev-dce2bda6/bronze/",
        "s3://solar-fleet-data-dev-dce2bda6/silver/",
        "s3://solar-fleet-data-dev-dce2bda6/gold/",
    ]
    for p in prefixes.values():
        for cp in canonical_prefixes:
            assert not p.startswith(cp), f"Prefix {p} violates isolation against {cp}"


# ==============================================================================
# 4. SEQUENTIAL STAGE PROGRESSION & FAILURE HALT
# ==============================================================================

def test_sequential_stage_progression_and_blocking():
    """Verify Stage 1 starts freely, but Stage 2 and 3 require prior pass."""
    mgr = BenchmarkExecutionManager(bucket_name="solar-fleet-data-dev-dce2bda6")

    # Stage 1 is always allowed first
    assert mgr.validate_next_stage(stage_num=1) is True

    # Stage 2 is blocked before Stage 1 completes
    assert mgr.validate_next_stage(stage_num=2) is False

    # Simulate Stage 1 PASS
    mgr.record_stage_execution(stage_num=1, actual_cost=0.22, status="PASS")
    assert 1 in mgr.completed_stages

    # Stage 2 is now unlocked
    assert mgr.validate_next_stage(stage_num=2) is True

    # Stage 3 remains blocked
    assert mgr.validate_next_stage(stage_num=3) is False

    # Simulate Stage 2 PASS
    mgr.record_stage_execution(stage_num=2, actual_cost=1.98, status="PASS")
    assert 2 in mgr.completed_stages

    # Stage 3 is now unlocked
    assert mgr.validate_next_stage(stage_num=3) is True


def test_failure_halts_progression():
    """Verify that a stage failure blocks subsequent stages."""
    mgr = BenchmarkExecutionManager(bucket_name="solar-fleet-data-dev-dce2bda6")

    # Stage 1 executed but failed
    mgr.record_stage_execution(stage_num=1, actual_cost=0.22, status="FAIL")
    assert 1 not in mgr.completed_stages

    # Stage 2 MUST remain blocked
    assert mgr.validate_next_stage(stage_num=2) is False


# ==============================================================================
# 5. BUDGET CAPPING & 3-STAGE PLAN VALIDATION
# ==============================================================================

def test_3stage_budget_summary():
    """Verify the 3-stage budget cap calculates to $54.00."""
    summary = get_3stage_budget_summary()
    assert summary["stages_count"] == 3
    assert summary["stage_targets_gb"] == [10.0, 100.0, 1000.0]
    assert summary["total_compute_cost"] == 37.40
    assert summary["total_s3_storage_cost"] == 1.70
    assert summary["total_s3_requests_cost"] == 3.50
    assert summary["total_monitoring_cost"] == 2.40
    assert summary["baseline_total_cost"] == 45.00
    assert summary["retry_buffer_20pct"] == 9.00
    assert summary["maximum_proposed_spending_cap"] == 54.00


def test_spending_cap_enforcement():
    """Verify spending cap prevents execution when cumulative spend exceeds $54.00."""
    mgr = BenchmarkExecutionManager(bucket_name="test-bucket", spending_cap=54.00)

    # Stage 1: $0.22 (cumulative: $0.22)
    mgr.record_stage_execution(1, 0.22, "PASS")
    assert mgr.cumulative_spend == 0.22

    # Stage 2: $1.98 (cumulative: $2.20)
    mgr.record_stage_execution(2, 1.98, "PASS")
    assert mgr.cumulative_spend == 2.20

    # Overbudget stage attempt ($55.00) must raise RuntimeError
    with pytest.raises(RuntimeError) as exc_info:
        mgr.record_stage_execution(3, 55.00, "RUNNING")
    assert "BUDGET CAP EXCEEDED" in str(exc_info.value)
