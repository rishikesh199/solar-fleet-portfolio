"""Unit tests for Data Quality rules, validation, and quarantine separation."""
import pytest
from glue.utils.quality import RecordDataQualityEngine

def test_completeness_check_passes():
    engine = RecordDataQualityEngine("pvdaq", "telemetry", "run_123")
    records = [{"site_id": "SITE_A", "power": 100}, {"site_id": "SITE_B", "power": 200}]
    res = engine.check_completeness(records, "site_id")
    assert res.passed is True
    assert res.failed_records == 0

def test_completeness_check_fails_with_nulls():
    engine = RecordDataQualityEngine("pvdaq", "telemetry", "run_123")
    records = [{"site_id": "SITE_A", "power": 100}, {"site_id": None, "power": 200}]
    res = engine.check_completeness(records, "site_id")
    assert res.passed is False
    assert res.failed_records == 1

def test_range_check_valid():
    engine = RecordDataQualityEngine("nsrdb", "irradiance", "run_123")
    records = [{"ghi": 500.0}, {"ghi": 950.0}, {"ghi": 0.0}]
    res = engine.check_range(records, "ghi", min_val=0.0, max_val=1500.0)
    assert res.passed is True
    assert res.failed_records == 0

def test_range_check_invalid_values():
    engine = RecordDataQualityEngine("nsrdb", "irradiance", "run_123")
    # Physically impossible negative or extreme GHI
    records = [{"ghi": -50.0}, {"ghi": 1800.0}, {"ghi": 400.0}]
    res = engine.check_range(records, "ghi", min_val=0.0, max_val=1500.0)
    assert res.passed is False
    assert res.failed_records == 2

def test_uniqueness_check():
    engine = RecordDataQualityEngine("pvdaq", "telemetry", "run_123")
    records = [
        {"site_id": "S1", "ts": "2026-01-01T00:00:00Z"},
        {"site_id": "S1", "ts": "2026-01-01T00:00:00Z"},  # Duplicate
        {"site_id": "S2", "ts": "2026-01-01T00:00:00Z"}
    ]
    res = engine.check_uniqueness(records, ["site_id", "ts"])
    assert res.passed is False
    assert res.failed_records == 1

def test_quarantine_includes_reason_and_metadata():
    engine = RecordDataQualityEngine("pvdaq", "telemetry", "run_test_456")
    records = [
        {"site_id": "SITE_OK", "power_kw": 50.0},
        {"site_id": None, "power_kw": 30.0},
        {"site_id": "SITE_NEG", "power_kw": -10.0}
    ]
    
    predicates = [
        lambda r: (r.get("site_id") is not None, "site_id cannot be null"),
        lambda r: (r.get("power_kw", 0) >= 0, "power_kw cannot be negative")
    ]
    
    valid, quarantine = engine.separate_valid_quarantine(records, ["site_id"], predicates)
    assert len(valid) == 1
    assert valid[0]["site_id"] == "SITE_OK"
    assert len(quarantine) == 2
    
    # Verify metadata fields are enriched on quarantine
    for q in quarantine:
        assert "quarantine_reason" in q
        assert q["source_system"] == "pvdaq"
        assert q["ingestion_run_id"] == "run_test_456"
        assert "quarantine_timestamp" in q
