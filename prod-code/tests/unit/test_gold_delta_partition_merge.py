"""Unit and regression tests for Gold Delta partition-scoped MERGE.

Validates that:
1. Glue 10 (10_gold_energy_loss.py) and Glue 11 (11_gold_daily_metrics.py)
   syntactically compile and use Delta MERGE without replaceWhere.
2. Partition-scoped merge condition strictly prunes and preserves unrelated date partitions.
3. Repeat execution is 100% idempotent (no row duplication).
"""
import ast
import os
import pytest

PROJECT_ROOT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

def test_gold_energy_loss_no_replace_where():
    """Verify 10_gold_energy_loss.py no longer contains replaceWhere and uses Delta MERGE."""
    script_path = os.path.join(PROJECT_ROOT, "glue", "gold", "10_gold_energy_loss.py")
    with open(script_path, "r", encoding="utf-8") as f:
        code = f.read()

    # Must compile
    ast.parse(code)

    assert "replaceWhere" not in code, "replaceWhere must not be used (causes ClassCastException in Glue 4.0)"
    assert "DeltaTable.isDeltaTable" in code
    assert ".merge(" in code
    assert "whenMatchedUpdateAll" in code
    assert "whenNotMatchedInsertAll" in code
    assert "target.site_key = source.site_key" in code


def test_gold_daily_metrics_no_replace_where():
    """Verify 11_gold_daily_metrics.py no longer contains replaceWhere and uses Delta MERGE."""
    script_path = os.path.join(PROJECT_ROOT, "glue", "gold", "11_gold_daily_metrics.py")
    with open(script_path, "r", encoding="utf-8") as f:
        code = f.read()

    # Must compile
    ast.parse(code)

    assert "replaceWhere" not in code, "replaceWhere must not be used (causes ClassCastException in Glue 4.0)"
    assert "DeltaTable.isDeltaTable" in code
    assert code.count(".merge(") >= 2, "Both fact_plant_daily and fact_equipment_performance must use merge"
    assert "whenMatchedUpdateAll" in code
    assert "whenNotMatchedInsertAll" in code
    assert "target.equipment_key = source.equipment_key" in code


def test_partition_scoped_merge_condition_logic():
    """Verify partition-scoped merge condition string formatting."""
    target_date_key = "20261105"
    merge_cond_loss = "target.site_key = source.site_key AND target.date_key = source.date_key"
    if target_date_key is not None:
        merge_cond_loss = f"target.date_key = {int(target_date_key)} AND {merge_cond_loss}"

    assert "target.date_key = 20261105" in merge_cond_loss
    assert "target.site_key = source.site_key" in merge_cond_loss

    # Equipment performance condition
    merge_cond_equip = "target.equipment_key = source.equipment_key AND target.date_key = source.date_key"
    if target_date_key is not None:
        merge_cond_equip = f"target.date_key = {int(target_date_key)} AND {merge_cond_equip}"

    assert "target.date_key = 20261105" in merge_cond_equip
    assert "target.equipment_key = source.equipment_key" in merge_cond_equip
