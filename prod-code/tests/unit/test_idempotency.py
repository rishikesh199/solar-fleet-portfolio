"""Unit tests for pipeline idempotency and merge logic."""
import pytest
from glue.utils.dedup import deduplicate_records, hash_record_dict

def simulate_lakehouse_merge(target_table, incoming_batch, business_keys, tracked_columns):
    """
    Simulates Delta Lake MERGE behavior:
    ON target.business_key == source.business_key
    WHEN MATCHED AND target.record_hash != source.record_hash THEN UPDATE
    WHEN NOT MATCHED THEN INSERT
    """
    target_dict = {tuple(r[k] for k in business_keys): dict(r) for r in target_table}
    
    inserts = 0
    updates = 0
    unchanged = 0
    
    for inc in incoming_batch:
        key = tuple(inc[k] for k in business_keys)
        inc_hash = hash_record_dict(inc, tracked_columns)
        inc_copy = dict(inc)
        inc_copy["record_hash"] = inc_hash
        
        if key not in target_dict:
            target_dict[key] = inc_copy
            inserts += 1
        elif target_dict[key].get("record_hash") != inc_hash:
            target_dict[key] = inc_copy
            updates += 1
        else:
            unchanged += 1
            
    return list(target_dict.values()), {"inserts": inserts, "updates": updates, "unchanged": unchanged}

def test_run_twice_no_duplicates():
    # Initial batch
    batch_1 = [
        {"site_id": "SITE_1", "timestamp": "2026-07-03T12:00:00Z", "energy_kwh": 50.0},
        {"site_id": "SITE_2", "timestamp": "2026-07-03T12:00:00Z", "energy_kwh": 75.0}
    ]
    target, stats1 = simulate_lakehouse_merge([], batch_1, ["site_id", "timestamp"], ["energy_kwh"])
    assert stats1["inserts"] == 2
    assert len(target) == 2

    # Run 2: EXACT SAME DATA ingested again (e.g. pipeline re-run or overlap window)
    target_after_run2, stats2 = simulate_lakehouse_merge(target, batch_1, ["site_id", "timestamp"], ["energy_kwh"])
    assert stats2["inserts"] == 0
    assert stats2["updates"] == 0
    assert stats2["unchanged"] == 2
    assert len(target_after_run2) == 2  # ZERO logical duplicates created!

def test_changed_record_updates_in_place():
    target = [
        {"site_id": "SITE_1", "timestamp": "2026-07-03T12:00:00Z", "energy_kwh": 50.0, "record_hash": hash_record_dict({"energy_kwh": 50.0}, ["energy_kwh"])}
    ]
    # Late correction received from sensor: energy updated to 52.0
    correction_batch = [
        {"site_id": "SITE_1", "timestamp": "2026-07-03T12:00:00Z", "energy_kwh": 52.0}
    ]
    target_after, stats = simulate_lakehouse_merge(target, correction_batch, ["site_id", "timestamp"], ["energy_kwh"])
    assert stats["inserts"] == 0
    assert stats["updates"] == 1
    assert len(target_after) == 1
    assert target_after[0]["energy_kwh"] == 52.0
