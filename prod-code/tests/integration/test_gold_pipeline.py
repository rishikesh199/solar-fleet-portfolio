"""Integration tests for Gold layer dimensions, facts, and energy loss calculations."""
import os
import pytest
import yaml

from glue.utils.business_rules import (
    calculate_expected_generation,
    calculate_energy_loss,
    calculate_performance_ratio,
    calculate_capacity_factor,
    classify_suspected_loss_reason
)


@pytest.mark.integration
def test_dimensions_created(sample_site_metadata):
    """Test Gold dimension contract compliance and SCD2 structure."""
    schema_dir = os.path.join(os.path.dirname(__file__), "..", "..", "schemas", "gold")
    assert os.path.isdir(schema_dir)

    expected_dims = ["dim_date.yaml", "dim_site.yaml", "dim_equipment.yaml", "dim_system.yaml"]
    for dim_file in expected_dims:
        path = os.path.join(schema_dir, dim_file)
        assert os.path.isfile(path), f"Missing Gold dimension schema: {dim_file}"

        with open(path, "r") as f:
            contract = yaml.safe_load(f)

        assert "dataset_name" in contract
        assert "fields" in contract
        field_names = [f["name"] for f in contract["fields"]]
        assert any(k.endswith("_key") for k in field_names)

    # Verify SCD2 fields on dim_site
    with open(os.path.join(schema_dir, "dim_site.yaml"), "r") as f:
        site_contract = yaml.safe_load(f)
    site_fields = [f["name"] for f in site_contract["fields"]]
    assert "effective_from" in site_fields
    assert "effective_to" in site_fields
    assert "is_current" in site_fields
    assert "record_hash" in site_fields


@pytest.mark.integration
def test_facts_created():
    """Verify all 5 Gold facts exist in schemas with correct grain and keys."""
    schema_dir = os.path.join(os.path.dirname(__file__), "..", "..", "schemas", "gold")

    facts = [
        "fact_generation_interval.yaml",
        "fact_weather_hourly.yaml",
        "fact_plant_daily.yaml",
        "fact_energy_loss.yaml",
        "fact_equipment_performance.yaml"
    ]

    for fact_file in facts:
        path = os.path.join(schema_dir, fact_file)
        assert os.path.isfile(path), f"Missing Gold fact schema: {fact_file}"

        with open(path, "r") as f:
            contract = yaml.safe_load(f)

        assert "grain" in contract
        field_names = [f["name"] for f in contract["fields"]]
        assert "date_key" in field_names


@pytest.mark.integration
def test_energy_loss_calculation_end_to_end(sample_site_metadata):
    """Test complete end-to-end energy loss formula, clamping, and 5-category classification."""
    site = sample_site_metadata[0]  # Site 10: 100 kWp capacity
    capacity_kwp = site["nameplate_capacity_kw"]
    daily_insolation_kwh_m2 = 6.0  # 6 peak sun hours

    # 1. Expected Generation: 6.0 * 100 * 0.85 = 510 kWh
    expected_kwh = calculate_expected_generation(daily_insolation_kwh_m2, capacity_kwp, derate_factor=0.85)
    assert expected_kwh == 510.0

    # 2. Case A: Normal operation with slight loss
    actual_kwh = 490.0
    loss_kwh, loss_pct = calculate_energy_loss(expected_kwh, actual_kwh)
    assert loss_kwh == 20.0
    assert round(loss_pct, 2) == round((20.0 / 510.0) * 100.0, 2)
    pr = calculate_performance_ratio(actual_kwh, daily_insolation_kwh_m2, capacity_kwp)
    assert round(pr, 4) == round(490.0 / 600.0, 4)

    # 3. Case B: Actual generation exceeds expected (clamped at 0.0)
    super_actual_kwh = 550.0
    clamped_loss, clamped_pct = calculate_energy_loss(expected_kwh, super_actual_kwh)
    assert clamped_loss == 0.0
    assert clamped_pct == 0.0

    # 4. Root cause classification
    assert classify_suspected_loss_reason(avg_irradiance_wm2=150.0, performance_ratio=0.7, data_completeness_pct=95.0, max_daylight_gap_hours=0.5) == "Suspected: LOW_IRRADIANCE"
    assert classify_suspected_loss_reason(avg_irradiance_wm2=600.0, performance_ratio=0.35, data_completeness_pct=95.0, max_daylight_gap_hours=0.5) == "Suspected: EQUIPMENT_UNDERPERFORMANCE"
    assert classify_suspected_loss_reason(avg_irradiance_wm2=600.0, performance_ratio=0.8, data_completeness_pct=65.0, max_daylight_gap_hours=0.5) == "Suspected: AVAILABILITY_GAP"
    assert classify_suspected_loss_reason(avg_irradiance_wm2=600.0, performance_ratio=0.8, data_completeness_pct=95.0, max_daylight_gap_hours=3.0) == "Suspected: DATA_GAP"
    assert classify_suspected_loss_reason(avg_irradiance_wm2=600.0, performance_ratio=0.8, data_completeness_pct=95.0, max_daylight_gap_hours=0.5) == "Suspected: UNKNOWN"
