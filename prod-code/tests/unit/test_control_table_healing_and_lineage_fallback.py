"""Unit tests for IngestionControl self-healing lease timeout and lineage replaceWhere fallback."""
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace
from typing import Any, Dict, List
from unittest.mock import MagicMock

import pytest

from glue.utils.control_table import IngestionControl
from glue.utils.lineage import write_lineage_delta_partition_scoped


class _FakeTable:
    def __init__(self):
        self.items: Dict[tuple, Dict[str, Any]] = {}
        self.update_calls: List[Dict[str, Any]] = []

    def get_item(self, Key):
        k = (Key["source_name"], Key["dataset_name"])
        if k in self.items:
            return {"Item": dict(self.items[k])}
        return {}

    def update_item(self, **kwargs):
        self.update_calls.append(kwargs)
        key = (kwargs["Key"]["source_name"], kwargs["Key"]["dataset_name"])
        expr = kwargs.get("UpdateExpression", "")
        vals = kwargs.get("ExpressionAttributeValues", {})
        item = self.items.setdefault(key, {"source_name": key[0], "dataset_name": key[1]})
        if ":status" in vals:
            item["status"] = vals[":status"]
        if ":err" in vals:
            item["failure_reason"] = vals[":err"]
        if ":zero" in vals:
            item["attempt_count"] = 0
        return {"Attributes": dict(item)}


def test_is_run_stale_detection():
    ctrl = IngestionControl.__new__(IngestionControl)
    ctrl.MAX_LEASE_SECONDS = 7200

    # Non-running items are never stale
    assert ctrl.is_run_stale({"status": "COMPLETED"}) is False
    assert ctrl.is_run_stale({"status": "FAILED"}) is False

    # Running item with recent start_time (10 mins ago) is NOT stale
    recent_ts = (datetime.now(timezone.utc) - timedelta(minutes=10)).isoformat()
    assert ctrl.is_run_stale({"status": "RUNNING", "start_time": recent_ts}) is False

    # Running item with old start_time (3 hours ago) IS stale
    old_ts = (datetime.now(timezone.utc) - timedelta(hours=3)).isoformat()
    assert ctrl.is_run_stale({"status": "RUNNING", "start_time": old_ts}) is True

    # Running item with missing or corrupt start_time is treated as stale
    assert ctrl.is_run_stale({"status": "RUNNING"}) is True
    assert ctrl.is_run_stale({"status": "RUNNING", "start_time": "invalid_date"}) is True


def test_recover_stale_run_transitions_to_failed():
    ctrl = IngestionControl.__new__(IngestionControl)
    ctrl.table = _FakeTable()
    old_ts = (datetime.now(timezone.utc) - timedelta(hours=4)).isoformat()
    ctrl.table.items[("pvdaq", "pv_performance")] = {
        "source_name": "pvdaq",
        "dataset_name": "pv_performance",
        "status": "RUNNING",
        "attempt_count": 6,
        "watermark_date": "2023-06-15",
        "start_time": old_ts,
        "last_run_id": "stale_attempt_6",
    }

    recovered = ctrl.recover_stale_run_if_needed("pvdaq", "pv_performance", max_lease_seconds=7200)
    assert recovered is True
    item = ctrl.table.items[("pvdaq", "pv_performance")]
    assert item["status"] == "FAILED"
    assert "timed out" in item["failure_reason"]


def test_reset_checkpoint_status():
    ctrl = IngestionControl.__new__(IngestionControl)
    ctrl.table = _FakeTable()
    ctrl.table.items[("pvdaq", "pv_performance")] = {
        "source_name": "pvdaq",
        "dataset_name": "pv_performance",
        "status": "RUNNING",
        "attempt_count": 6,
        "watermark_date": "2023-06-15",
    }

    attrs = ctrl.reset_checkpoint_status(
        source_name="pvdaq",
        dataset_name="pv_performance",
        target_status="COMPLETED",
        reset_attempt_count=True,
    )
    assert attrs["status"] == "COMPLETED"
    assert attrs["attempt_count"] == 0


def test_lineage_replace_where_catches_class_cast_exception_and_falls_back():
    """Verify that if replaceWhere throws ClassCastException / DeleteFromTable, lineage falls back to delete + append."""
    deleted_preds = []
    appended_rows = []

    class _MockDeltaTable:
        @staticmethod
        def isDeltaTable(_spark, _path):
            return True

        @staticmethod
        def forPath(_spark, _path):
            return _MockDeltaTable()

        def delete(self, pred):
            deleted_preds.append(pred)

    class _ThrowingWriter:
        def __init__(self):
            self.mode_val = None

        def format(self, _fmt):
            return self

        def mode(self, m):
            self.mode_val = m
            return self

        def partitionBy(self, *_cols):
            return self

        def option(self, _k, _v):
            return self

        def save(self, _path):
            if self.mode_val == "overwrite":
                raise Exception("java.lang.ClassCastException: org.apache.spark.sql.catalyst.plans.logical.DeleteFromTable cannot be cast to org.apache.spark.sql.delta.commands.DeleteCommand")
            elif self.mode_val == "append":
                appended_rows.append({"status": "appended"})

    class _MockSparkDF:
        def filter(self, _expr):
            return self

        def limit(self, _n):
            return self

        def count(self):
            return 5

        @property
        def write(self):
            return _ThrowingWriter()

    class _MockCol:
        def isin(self, _vals):
            return self

    class _MockF:
        @staticmethod
        def col(_c):
            return _MockCol()

    ran = write_lineage_delta_partition_scoped(
        spark=SimpleNamespace(),
        combined_lineage=_MockSparkDF(),
        target_lineage_path="s3://solar-fleet-data-prod/gold/lineage/bridge/",
        target_date_keys=[20200723],
        delta_table_cls=_MockDeltaTable,
        f_module=_MockF,
    )
    assert ran is True
    assert deleted_preds == ["date_key = 20200723"]
    assert len(appended_rows) == 1
