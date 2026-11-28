"""Unit tests for schema comparison and evolution tracking."""
import pytest
from glue.utils.schema_utils import (
    compare_dict_schemas,
    detect_schema_version,
    alert_on_breaking_changes,
    SchemaChange
)

def test_detect_new_column():
    current = {"site_id": "string", "power_kw": "double"}
    incoming = {"site_id": "string", "power_kw": "double", "voltage_v": "double"}
    
    changes = compare_dict_schemas(current, incoming)
    assert len(changes) == 1
    assert changes[0].change_type == "ADDED"
    assert changes[0].column_name == "voltage_v"
    assert changes[0].severity == "INFO"

def test_detect_removed_column():
    current = {"site_id": "string", "power_kw": "double", "legacy_col": "string"}
    incoming = {"site_id": "string", "power_kw": "double"}
    
    changes = compare_dict_schemas(current, incoming)
    assert len(changes) == 1
    assert changes[0].change_type == "REMOVED"
    assert changes[0].column_name == "legacy_col"
    assert changes[0].severity == "WARNING"

def test_detect_type_change():
    current = {"site_id": "string", "power_kw": "double"}
    incoming = {"site_id": "string", "power_kw": "string"}
    
    changes = compare_dict_schemas(current, incoming)
    assert len(changes) == 1
    assert changes[0].change_type == "TYPE_CHANGED"
    assert changes[0].column_name == "power_kw"
    assert changes[0].severity == "CRITICAL"

def test_alert_on_breaking_changes():
    changes = [
        SchemaChange("ADDED", "voltage", "NONE", "double", "INFO"),
        SchemaChange("TYPE_CHANGED", "power", "double", "string", "CRITICAL")
    ]
    with pytest.raises(ValueError) as exc:
        alert_on_breaking_changes(changes)
    assert "Breaking schema changes detected" in str(exc.value)

def test_no_breaking_changes_passes():
    changes = [
        SchemaChange("ADDED", "voltage", "NONE", "double", "INFO"),
        SchemaChange("REMOVED", "old_flag", "boolean", "NONE", "WARNING")
    ]
    # Should not raise
    alert_on_breaking_changes(changes)

def test_schema_version_tracking():
    v1 = detect_schema_version(["site_id", "power_kw", "temp_c"])
    v2 = detect_schema_version(["temp_c", "site_id", "power_kw"])
    # Order-independent signature
    assert v1 == v2

    v3 = detect_schema_version(["site_id", "power_kw", "temp_c", "voltage_v"])
    assert v1 != v3
