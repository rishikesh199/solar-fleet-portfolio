"""Integration tests for Silver layer standardization, deduplication, and separation."""
from datetime import datetime, timezone
import os
import pytest
import yaml

from glue.utils.timestamp_utils import parse_timestamp, normalize_to_utc
from glue.utils.unit_utils import UnitConverter
from glue.utils.dedup import deduplicate_records


@pytest.mark.integration
def test_standardize_end_to_end():
    """Test full Silver standardization: timestamp parsing, timezone UTC conversion, unit conversion."""
    converter = UnitConverter()

    # 1. Inconsistent raw records
    raw_records = [
        {
            "site_id": " 10 ",  # whitespace
            "timestamp_str": "06/01/2023 12:00:00",  # US format
            "power_val": 85000.0,
            "power_unit": "W",
            "temp_val": 86.0,
            "temp_unit": "F"
        },
        {
            "site_id": "10",
            "timestamp_str": "2023-06-01T12:15:00Z",  # ISO format
            "power_val": 87.5,
            "power_unit": "kW",
            "temp_val": 30.0,
            "temp_unit": "C"
        }
    ]

    standardized = []
    for r in raw_records:
        parsed_dt = parse_timestamp(r["timestamp_str"])
        assert parsed_dt is not None
        utc_dt = normalize_to_utc(parsed_dt, source_timezone="UTC")

        power_kw = converter.convert(r["power_val"], r["power_unit"], "kW")
        temp_c = converter.convert(r["temp_val"], r["temp_unit"], "C")

        standardized.append({
            "site_id": r["site_id"].strip(),
            "event_timestamp_utc": utc_dt.isoformat(),
            "ac_power_kw": round(power_kw, 2),
            "ambient_temp_c": round(temp_c, 2)
        })

    assert len(standardized) == 2
    assert standardized[0]["site_id"] == "10"
    assert standardized[0]["ac_power_kw"] == 85.0  # 85,000 W -> 85.0 kW
    assert standardized[0]["ambient_temp_c"] == 30.0  # 86 F -> 30.0 C
    assert standardized[1]["ac_power_kw"] == 87.5
    assert standardized[1]["ambient_temp_c"] == 30.0


@pytest.mark.integration
def test_deduplicate_end_to_end():
    """Test deduplication keeps latest ingested record and identifies duplicates."""
    records = [
        {
            "site_id": "10",
            "event_timestamp_utc": "2023-06-01T12:00:00Z",
            "ac_power_kw": 80.0,
            "ingest_timestamp": "2023-06-01T12:05:00Z"
        },
        {
            "site_id": "10",
            "event_timestamp_utc": "2023-06-01T12:00:00Z",  # Duplicate business key
            "ac_power_kw": 85.0,  # Updated reading
            "ingest_timestamp": "2023-06-01T12:10:00Z"  # Later ingest
        },
        {
            "site_id": "10",
            "event_timestamp_utc": "2023-06-01T12:15:00Z",
            "ac_power_kw": 90.0,
            "ingest_timestamp": "2023-06-01T12:20:00Z"
        }
    ]

    deduped = deduplicate_records(
        records=records,
        business_key_cols=["site_id", "event_timestamp_utc"],
        order_col="ingest_timestamp"
    )

    assert len(deduped) == 2
    # Check that latest value (85.0 kW) was preserved
    match = [r for r in deduped if r["event_timestamp_utc"] == "2023-06-01T12:00:00Z"][0]
    assert match["ac_power_kw"] == 85.0


@pytest.mark.integration
def test_silver_delta_table_created():
    """Verify distinct Silver table definitions exist and match contracts (resolves DEF-18)."""
    schema_dir = os.path.join(os.path.dirname(__file__), "..", "..", "schemas", "silver")
    assert os.path.isdir(schema_dir)

    expected_tables = [
        "pv_measurements.yaml",
        "nsrdb_hourly.yaml",
        "nasa_power_hourly.yaml",
        "eia_generation.yaml"
    ]

    for table_file in expected_tables:
        path = os.path.join(schema_dir, table_file)
        assert os.path.isfile(path), f"Missing Silver entity schema: {table_file}"

        with open(path, "r") as f:
            contract = yaml.safe_load(f)

        assert "dataset_name" in contract
        assert "fields" in contract
        field_names = [f["name"] for f in contract["fields"]]
        assert "event_timestamp_utc" in field_names or "period" in field_names
