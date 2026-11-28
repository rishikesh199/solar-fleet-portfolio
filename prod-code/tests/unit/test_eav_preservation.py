"""Unit tests for PVDAQ source-faithful Bronze EAV data preservation and Silver calibration (Section 2).

Verifies:
- unknown metric IDs handled without data loss
- multiple metrics per timestamp preserved
- missing optional metrics handled gracefully
- missing unit metadata flagged appropriately
- calibrated scale/offset applied according to source semantics
- systems with heterogeneous schemas/metric availability handled reliably
"""
import pytest
from glue.utils.eav_utils import calibrate_and_standardize_metric, pivot_eav_to_wide


def test_unknown_metric_id_handled_without_loss():
    """Verify unknown sensor metric IDs are preserved as unknown_<id> with UNKNOWN_METRIC_ID flag."""
    res = calibrate_and_standardize_metric(
        metric_id="sensor_99_custom_pyranometer",
        raw_value=850.5
    )
    assert res["metric_id"] == "sensor_99_custom_pyranometer"
    assert res["canonical_name"] == "unknown_sensor_99_custom_pyranometer"
    assert res["canonical_value"] == 850.5
    assert "UNKNOWN_METRIC_ID" in res["quality_flags"]


def test_scaled_measurements_apply_source_scale_and_offset():
    """Verify calibration multiplier and offset are applied before unit conversion."""
    custom_metadata = {
        "ac_power": {
            "common_name": "ac_power_kw",
            "units": "W",
            "calc_scale": 1.05,  # 5% calibration correction
            "calc_offset": -10.0,
            "canonical_unit": "kW"
        }
    }
    # Raw 1000 W -> calibrated: (1000 * 1.05) - 10 = 1040 W -> 1.04 kW
    res = calibrate_and_standardize_metric(
        metric_id="ac_power",
        raw_value=1000.0,
        metadata_registry=custom_metadata
    )
    assert res["calibrated_value"] == 1040.0
    assert pytest.approx(res["canonical_value"], 0.001) == 1.04
    assert res["canonical_unit"] == "kW"
    assert "CALIBRATION_SCALED" in res["quality_flags"]


def test_missing_unit_metadata_flagged():
    """Verify metric with missing unit definition is preserved and flagged MISSING_UNIT_METADATA."""
    custom_metadata = {
        "aux_voltage": {
            "common_name": "aux_voltage",
            "units": "",  # missing unit
            "calc_scale": 1.0,
            "calc_offset": 0.0,
            "canonical_unit": "UNKNOWN"
        }
    }
    res = calibrate_and_standardize_metric(
        metric_id="aux_voltage",
        raw_value=240.0,
        metadata_registry=custom_metadata
    )
    assert res["canonical_value"] == 240.0
    assert "MISSING_UNIT_METADATA" in res["quality_flags"]


def test_multiple_metrics_per_timestamp_pivoted_cleanly():
    """Verify multiple distinct metrics for the exact same system and timestamp are aggregated."""
    eav_records = [
        {"system_id": "10", "measured_on": "2023-06-01 12:00:00", "metric_id": "ac_power", "raw_value": 85000.0},
        {"system_id": "10", "measured_on": "2023-06-01 12:00:00", "metric_id": "dc_power", "raw_value": 90000.0},
        {"system_id": "10", "measured_on": "2023-06-01 12:00:00", "metric_id": "poa_irradiance", "raw_value": 950.0},
        {"system_id": "10", "measured_on": "2023-06-01 12:00:00", "metric_id": "ambient_temp", "raw_value": 28.5},
    ]
    wide = pivot_eav_to_wide(eav_records)
    assert len(wide) == 1
    row = wide[0]
    assert row["system_id"] == "10"
    assert row["ac_power_kw"] == 85.0
    assert row["dc_power_kw"] == 90.0
    assert row["poa_irradiance_w_m2"] == 950.0
    assert row["ambient_temp_c"] == 28.5


def test_systems_with_different_metric_availability():
    """
    Verify systems with different sensor suites (e.g. system 10 has ambient and module temp,
    system 1202 has only ambient temp and irradiance) are pivoted without schema collision.
    """
    eav_records = [
        # System 10 has complete meteorological instrumentation
        {"system_id": "10", "measured_on": "2023-06-01 12:00:00", "metric_id": "ac_power", "raw_value": 85000.0},
        {"system_id": "10", "measured_on": "2023-06-01 12:00:00", "metric_id": "module_temp", "raw_value": 45.2},
        # System 1202 lacks module temp but has an unmodeled auxiliary inverter channel
        {"system_id": "1202", "measured_on": "2023-06-01 12:00:00", "metric_id": "ac_power", "raw_value": 210000.0},
        {"system_id": "1202", "measured_on": "2023-06-01 12:00:00", "metric_id": "inverter_fan_speed_rpm", "raw_value": 1800.0},
    ]
    wide = pivot_eav_to_wide(eav_records)
    assert len(wide) == 2

    sys10 = next(r for r in wide if r["system_id"] == "10")
    assert sys10["ac_power_kw"] == 85.0
    assert sys10["module_temp_c"] == 45.2
    assert sys10["unknown_metrics"] == {}

    sys1202 = next(r for r in wide if r["system_id"] == "1202")
    assert sys1202["ac_power_kw"] == 210.0
    assert sys1202["module_temp_c"] is None
    assert "unknown_inverter_fan_speed_rpm" in sys1202["unknown_metrics"]
    assert sys1202["unknown_metrics"]["unknown_inverter_fan_speed_rpm"] == 1800.0
