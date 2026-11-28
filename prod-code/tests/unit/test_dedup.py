"""Unit tests for deduplication and hashing logic."""
import pytest
from glue.utils.dedup import hash_record_dict, deduplicate_records

def test_record_hash_generation():
    rec = {"site_id": "SITE_01", "ts": "2026-07-03T12:00:00Z", "power_kw": 50.5}
    h1 = hash_record_dict(rec, ["site_id", "ts", "power_kw"])
    assert len(h1) == 32
    assert isinstance(h1, str)

def test_record_hash_deterministic():
    rec1 = {"site_id": "SITE_01", "power_kw": 100.0}
    rec2 = {"site_id": "SITE_01", "power_kw": 100.0}
    assert hash_record_dict(rec1, ["site_id", "power_kw"]) == hash_record_dict(rec2, ["site_id", "power_kw"])

def test_exact_dedup_removes_duplicates():
    records = [
        {"site_id": "SITE_01", "timestamp": "2026-07-03T12:00:00Z", "ingest_timestamp": "2026-07-03T12:05:00Z", "val": 10},
        {"site_id": "SITE_01", "timestamp": "2026-07-03T12:00:00Z", "ingest_timestamp": "2026-07-03T12:01:00Z", "val": 8},
        {"site_id": "SITE_02", "timestamp": "2026-07-03T12:00:00Z", "ingest_timestamp": "2026-07-03T12:02:00Z", "val": 20},
    ]
    deduped = deduplicate_records(records, ["site_id", "timestamp"], "ingest_timestamp")
    assert len(deduped) == 2
    
    # SITE_01 should retain val=10 (later ingest_timestamp)
    site_01 = next(r for r in deduped if r["site_id"] == "SITE_01")
    assert site_01["val"] == 10

def test_no_duplicates_unchanged():
    records = [
        {"id": 1, "ingest_timestamp": "2026-01-01"},
        {"id": 2, "ingest_timestamp": "2026-01-01"},
    ]
    deduped = deduplicate_records(records, ["id"])
    assert len(deduped) == 2
