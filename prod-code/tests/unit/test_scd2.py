"""Unit tests for Slowly Changing Dimension Type 2 (SCD2) logic."""
import pytest
from glue.utils.scd2 import apply_scd2_records

def test_initial_load_all_current():
    incoming = [
        {"site_id": "SITE_1", "capacity_kw": 100.0, "module_type": "Mono-Si"},
        {"site_id": "SITE_2", "capacity_kw": 250.0, "module_type": "Poly-Si"}
    ]
    results, metrics = apply_scd2_records(
        current_records=[],
        incoming_records=incoming,
        business_key_cols=["site_id"],
        tracked_cols=["capacity_kw", "module_type"],
        effective_time="2026-01-01T00:00:00Z"
    )
    assert metrics["inserts"] == 2
    assert metrics["updates"] == 0
    assert metrics["unchanged"] == 0
    assert len(results) == 2
    for r in results:
        assert r["is_current"] is True
        assert r["effective_to"] == "9999-12-31 23:59:59"
        assert r["effective_from"] == "2026-01-01T00:00:00Z"

def test_attribute_change_creates_new_version_and_closes_old():
    initial_records = [
        {
            "site_id": "SITE_1",
            "capacity_kw": 100.0,
            "module_type": "Mono-Si",
            "record_hash": "hash_v1",
            "effective_from": "2024-01-01T00:00:00Z",
            "effective_to": "9999-12-31 23:59:59",
            "is_current": True
        }
    ]
    # SITE_1 capacity upgraded from 100 kW to 150 kW
    incoming = [
        {"site_id": "SITE_1", "capacity_kw": 150.0, "module_type": "Mono-Si"}
    ]
    results, metrics = apply_scd2_records(
        current_records=initial_records,
        incoming_records=incoming,
        business_key_cols=["site_id"],
        tracked_cols=["capacity_kw", "module_type"],
        effective_time="2026-06-01T00:00:00Z"
    )
    assert metrics["inserts"] == 0
    assert metrics["updates"] == 1
    assert metrics["unchanged"] == 0
    assert len(results) == 2  # 1 historical closed + 1 current active

    old_rec = next(r for r in results if not r["is_current"])
    assert old_rec["capacity_kw"] == 100.0
    assert old_rec["effective_to"] == "2026-06-01T00:00:00Z"

    new_rec = next(r for r in results if r["is_current"])
    assert new_rec["capacity_kw"] == 150.0
    assert new_rec["effective_from"] == "2026-06-01T00:00:00Z"
    assert new_rec["effective_to"] == "9999-12-31 23:59:59"

def test_no_change_no_new_version():
    initial_records = [
        {
            "site_id": "SITE_1",
            "capacity_kw": 100.0,
            "module_type": "Mono-Si",
            "effective_from": "2024-01-01T00:00:00Z",
            "effective_to": "9999-12-31 23:59:59",
            "is_current": True
        }
    ]
    # First compute hash on initial
    from glue.utils.scd2 import hash_tracked_columns
    initial_records[0]["record_hash"] = hash_tracked_columns(initial_records[0], ["capacity_kw", "module_type"])

    # Incoming with identical data
    incoming = [{"site_id": "SITE_1", "capacity_kw": 100.0, "module_type": "Mono-Si"}]
    results, metrics = apply_scd2_records(
        current_records=initial_records,
        incoming_records=incoming,
        business_key_cols=["site_id"],
        tracked_cols=["capacity_kw", "module_type"],
        effective_time="2026-07-01T00:00:00Z"
    )
    assert metrics["inserts"] == 0
    assert metrics["updates"] == 0
    assert metrics["unchanged"] == 1
    assert len(results) == 1
    assert results[0]["is_current"] is True


def test_multiple_sequential_updates():
    # Initial load: site 10 with 100 kW
    step1_records, m1 = apply_scd2_records(
        current_records=[],
        incoming_records=[{"site_id": "SITE_1", "capacity_kw": 100.0, "module_type": "Mono-Si"}],
        business_key_cols=["site_id"],
        tracked_cols=["capacity_kw", "module_type"],
        effective_time="2024-01-01T00:00:00Z"
    )
    assert m1["inserts"] == 1
    assert len(step1_records) == 1

    # Second load: site 10 capacity expanded to 150 kW
    step2_records, m2 = apply_scd2_records(
        current_records=step1_records,
        incoming_records=[{"site_id": "SITE_1", "capacity_kw": 150.0, "module_type": "Mono-Si"}],
        business_key_cols=["site_id"],
        tracked_cols=["capacity_kw", "module_type"],
        effective_time="2025-01-01T00:00:00Z"
    )
    assert m2["updates"] == 1
    assert len(step2_records) == 2

    # Third load: site 10 repowered with Bifacial modules
    step3_records, m3 = apply_scd2_records(
        current_records=step2_records,
        incoming_records=[{"site_id": "SITE_1", "capacity_kw": 150.0, "module_type": "Bifacial"}],
        business_key_cols=["site_id"],
        tracked_cols=["capacity_kw", "module_type"],
        effective_time="2026-01-01T00:00:00Z"
    )
    assert m3["updates"] == 1
    assert len(step3_records) == 3

    current = [r for r in step3_records if r["is_current"]]
    historical = [r for r in step3_records if not r["is_current"]]
    assert len(current) == 1
    assert len(historical) == 2
    assert current[0]["module_type"] == "Bifacial"
    assert current[0]["effective_to"] == "9999-12-31 23:59:59"


def test_idempotent_reexecution():
    # Re-running the exact same incoming batch produces 0 updates and 0 inserts
    initial, _ = apply_scd2_records(
        current_records=[],
        incoming_records=[{"site_id": "SITE_1", "capacity_kw": 100.0, "module_type": "Mono-Si"}],
        business_key_cols=["site_id"],
        tracked_cols=["capacity_kw", "module_type"],
        effective_time="2024-01-01T00:00:00Z"
    )
    # Re-run same batch
    rerun, m = apply_scd2_records(
        current_records=initial,
        incoming_records=[{"site_id": "SITE_1", "capacity_kw": 100.0, "module_type": "Mono-Si"}],
        business_key_cols=["site_id"],
        tracked_cols=["capacity_kw", "module_type"],
        effective_time="2024-01-01T00:00:00Z"
    )
    assert m["inserts"] == 0
    assert m["updates"] == 0
    assert m["unchanged"] == 1
    assert len(rerun) == 1
    assert rerun[0]["is_current"] is True


def test_crash_recovery_unchanged_snapshot_heals_dimension():
    """Verify that if a prior run crashed after closing records leaving no active version,
    an unchanged re-run heals and reactivates the record rather than duplicating or failing."""
    # State simulating crash after closing old record: is_current=False for all records of SITE_1
    from glue.utils.scd2 import hash_tracked_columns
    site_hash = hash_tracked_columns({"capacity_kw": 100.0, "module_type": "Mono-Si"}, ["capacity_kw", "module_type"])
    orphaned_records = [
        {
            "site_id": "SITE_1",
            "capacity_kw": 100.0,
            "module_type": "Mono-Si",
            "record_hash": site_hash,
            "effective_from": "2024-01-01T00:00:00Z",
            "effective_to": "2025-01-01T00:00:00Z",
            "is_current": False  # Left false by crash!
        }
    ]
    incoming = [{"site_id": "SITE_1", "capacity_kw": 100.0, "module_type": "Mono-Si"}]
    results, metrics = apply_scd2_records(
        current_records=orphaned_records,
        incoming_records=incoming,
        business_key_cols=["site_id"],
        tracked_cols=["capacity_kw", "module_type"],
        effective_time="2025-01-01T00:00:00Z"
    )
    assert metrics["recovered"] == 1
    assert metrics["unchanged"] == 1
    assert len(results) == 1
    assert results[0]["is_current"] is True
    assert results[0]["effective_to"] == "9999-12-31 23:59:59"


def test_crash_recovery_changed_attributes_heals_dimension():
    """Verify that if a crash left no active version and new incoming data arrives with changes,
    a new active record is created and the dimension is healed."""
    from glue.utils.scd2 import hash_tracked_columns
    old_hash = hash_tracked_columns({"capacity_kw": 100.0, "module_type": "Mono-Si"}, ["capacity_kw", "module_type"])
    orphaned_records = [
        {
            "site_id": "SITE_1",
            "capacity_kw": 100.0,
            "module_type": "Mono-Si",
            "record_hash": old_hash,
            "effective_from": "2024-01-01T00:00:00Z",
            "effective_to": "2025-01-01T00:00:00Z",
            "is_current": False
        }
    ]
    # Incoming with new capacity
    incoming = [{"site_id": "SITE_1", "capacity_kw": 200.0, "module_type": "Mono-Si"}]
    results, metrics = apply_scd2_records(
        current_records=orphaned_records,
        incoming_records=incoming,
        business_key_cols=["site_id"],
        tracked_cols=["capacity_kw", "module_type"],
        effective_time="2025-06-01T00:00:00Z"
    )
    assert metrics["recovered"] == 1
    assert metrics["updates"] == 1
    assert len(results) == 2
    active = [r for r in results if r["is_current"]]
    assert len(active) == 1
    assert active[0]["capacity_kw"] == 200.0
    assert active[0]["is_current"] is True


def test_duplicate_incoming_keys_in_batch():
    """Verify that multiple incoming records for the same business key within one batch are deduplicated."""
    incoming = [
        {"site_id": "SITE_1", "capacity_kw": 100.0, "module_type": "Mono-Si"},
        {"site_id": "SITE_1", "capacity_kw": 120.0, "module_type": "Mono-Si"},  # Newer in batch
    ]
    results, metrics = apply_scd2_records(
        current_records=[],
        incoming_records=incoming,
        business_key_cols=["site_id"],
        tracked_cols=["capacity_kw", "module_type"],
        effective_time="2026-01-01T00:00:00Z"
    )
    assert metrics["inserts"] == 1
    assert metrics["total_processed"] == 1
    assert len(results) == 1
    assert results[0]["capacity_kw"] == 120.0
    assert results[0]["is_current"] is True


def test_null_attribute_tracking():
    """Verify that NULL / None values in tracked columns do not throw exceptions or create invalid hashes."""
    incoming1 = [{"site_id": "SITE_1", "capacity_kw": None, "module_type": "Mono-Si"}]
    results1, m1 = apply_scd2_records(
        current_records=[],
        incoming_records=incoming1,
        business_key_cols=["site_id"],
        tracked_cols=["capacity_kw", "module_type"],
        effective_time="2026-01-01T00:00:00Z"
    )
    assert m1["inserts"] == 1
    assert results1[0]["capacity_kw"] is None

    # Update capacity from None to 100.0
    incoming2 = [{"site_id": "SITE_1", "capacity_kw": 100.0, "module_type": "Mono-Si"}]
    results2, m2 = apply_scd2_records(
        current_records=results1,
        incoming_records=incoming2,
        business_key_cols=["site_id"],
        tracked_cols=["capacity_kw", "module_type"],
        effective_time="2026-02-01T00:00:00Z"
    )
    assert m2["updates"] == 1
    assert len(results2) == 2

