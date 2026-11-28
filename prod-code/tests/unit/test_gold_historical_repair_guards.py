"""Targeted regression tests for 09 source-date_key MERGE guard & 11/lineage partition-scoped writes.

NOTE ON EXECUTION RUNTIME:
Local `.venv` does not contain PySpark or Delta Engine (`pyspark` / `delta` absent).
These tests exercise real helper functions `align_generation_to_target_date_keys` and
`write_lineage_delta_partition_scoped` against in-memory Python DataFrame/DeltaTable
mocks and inspect exact script AST/argument contracts. Real Spark/Delta behavior is
verified only during an AWS Glue execution or Docker Spark container run.
"""
from __future__ import annotations

import ast
import importlib
from datetime import datetime, timezone
from pathlib import Path
from types import SimpleNamespace
from typing import Any, Dict, List

import pytest

from glue.utils.lineage import write_lineage_delta_partition_scoped
from glue.utils.spark_optimization import (
    build_partition_merge_predicate,
    compute_lookback_window,
)

gold09_mod = importlib.import_module("glue.gold.09_gold_generation")
PROJECT_ROOT = Path(__file__).resolve().parents[2]


class _FakeIsInExpr:
    def __init__(self, col_name: str, values: List[int]):
        self.col_name = col_name
        self.values = set(values)

    def eval(self, row: Dict[str, Any]) -> bool:
        return row.get(self.col_name) in self.values


class _FakeCol:
    def __init__(self, name: str):
        self.name = name

    def isin(self, values: List[int]) -> _FakeIsInExpr:
        return _FakeIsInExpr(self.name, values)


class _FakeF:
    @staticmethod
    def col(name: str) -> _FakeCol:
        return _FakeCol(name)


class _FakeSparkDF:
    def __init__(self, rows: List[Dict[str, Any]], store: Dict[str, List[Dict[str, Any]]] | None = None):
        self.rows = [dict(r) for r in rows]
        self._store = store

    def filter(self, expr: _FakeIsInExpr) -> "_FakeSparkDF":
        return _FakeSparkDF([r for r in self.rows if expr.eval(r)], store=self._store)

    def limit(self, n: int) -> "_FakeSparkDF":
        return _FakeSparkDF(self.rows[:n], store=self._store)

    def count(self) -> int:
        return len(self.rows)

    @property
    def write(self):
        parent = self

        class _Writer:
            def __init__(self):
                self._mode = None
                self._options = {}

            def format(self, _fmt):
                return self

            def mode(self, m):
                self._mode = m
                return self

            def partitionBy(self, *_cols):
                return self

            def option(self, k, v):
                self._options[k] = v
                return self

            def save(self, path):
                assert parent._store is not None
                if self._mode == "overwrite":
                    replace_where = self._options.get("replaceWhere")
                    if replace_where:
                        dks = {int(num) for num in replace_where.replace("IN", "").replace("=", "").replace("(", "").replace(")", "").replace(",", " ").split() if num.isdigit()}
                        remaining = [r for r in parent._store.get(path, []) if r["date_key"] not in dks]
                        remaining.extend(dict(r) for r in parent.rows)
                        parent._store[path] = remaining
                    else:
                        parent._store[path] = [dict(r) for r in parent.rows]
                elif self._mode == "append":
                    parent._store.setdefault(path, []).extend(dict(r) for r in parent.rows)

        return _Writer()


def test_09_align_generation_prevents_utc_hst_prior_day_duplicate_insert():
    """UTC 2020-07-23T00:00..09:59Z maps to HST date_key=20200722; guard removes it before target.date_key IN (20200723,20200724) MERGE."""
    win = compute_lookback_window("2020-07-24", lookback_days=2, boundary_pad_days=0)
    assert win["target_start_utc"] == "2020-07-23T00:00:00Z"
    assert win["target_end_exclusive_utc"] == "2020-07-25T00:00:00Z"
    assert win["target_date_keys"] == [20200723, 20200724]

    # Simulated fact_gen produced from UTC read [2020-07-23T00:00Z, 2020-07-25T00:00Z) converted to Pacific/Honolulu (UTC-10)
    utc_mapped_rows = [
        # UTC 2020-07-23 05:00Z -> HST 2020-07-22 19:00 -> date_key=20200722 (OUTSIDE target_date_keys!)
        {"site_key": 2105, "equipment_key": 8, "date_key": 20200722, "event_timestamp_utc": "2020-07-23T05:00:00Z", "ac_power_kw": 0.0, "energy_kwh": 0.0},
        # UTC 2020-07-23 16:38:08Z -> HST 2020-07-23 06:38:08 -> repaired NULLs in date_key=20200723
        {"site_key": 2105, "equipment_key": 8, "date_key": 20200723, "event_timestamp_utc": "2020-07-23T16:38:08Z", "ac_power_kw": None, "energy_kwh": None},
        # UTC 2020-07-24 09:45Z -> HST 2020-07-23 23:45 -> date_key=20200723 (evening HST belongs to July 23!)
        {"site_key": 2105, "equipment_key": 8, "date_key": 20200723, "event_timestamp_utc": "2020-07-24T09:45:00Z", "ac_power_kw": 0.0, "energy_kwh": 0.0},
        # UTC 2020-07-24 22:00Z -> HST 2020-07-24 12:00 -> partial date_key=20200724 (00:00..13:59 HST only)
        {"site_key": 2105, "equipment_key": 8, "date_key": 20200724, "event_timestamp_utc": "2020-07-24T22:00:00Z", "ac_power_kw": 1.0, "energy_kwh": 0.25},
    ]

    guarded_df = gold09_mod.align_generation_to_target_date_keys(_FakeSparkDF(utc_mapped_rows), win, f_module=_FakeF)
    source_keys = {r["date_key"] for r in guarded_df.rows}
    assert source_keys == {20200723, 20200724}
    assert 20200722 not in source_keys

    # Simulate Delta MERGE against existing target containing 20200722, bad 20200723, and full 20200724 (including late HST 2020-07-25T05:00Z)
    merge_pred = build_partition_merge_predicate(win["target_date_keys"], ["site_key", "event_timestamp_utc", "equipment_key"])
    assert "target.date_key IN (20200723, 20200724)" in merge_pred

    target_rows = [
        {"site_key": 2105, "equipment_key": 8, "date_key": 20200722, "event_timestamp_utc": "2020-07-23T05:00:00Z", "ac_power_kw": 0.0, "energy_kwh": 0.0},
        {"site_key": 2105, "equipment_key": 8, "date_key": 20200723, "event_timestamp_utc": "2020-07-23T16:38:08Z", "ac_power_kw": -3.29637e+25, "energy_kwh": -9.156583333333333e+21},
        {"site_key": 2105, "equipment_key": 8, "date_key": 20200723, "event_timestamp_utc": "2020-07-24T09:45:00Z", "ac_power_kw": 0.0, "energy_kwh": 0.0},
        {"site_key": 2105, "equipment_key": 8, "date_key": 20200724, "event_timestamp_utc": "2020-07-24T22:00:00Z", "ac_power_kw": 1.0, "energy_kwh": 0.25},
        {"site_key": 2105, "equipment_key": 8, "date_key": 20200724, "event_timestamp_utc": "2020-07-25T05:00:00Z", "ac_power_kw": 0.0, "energy_kwh": 0.0},
    ]

    # Exact Delta MERGE simulation enforcing target.date_key IN target_date_keys
    allowed_dks = set(win["target_date_keys"])
    for s in guarded_df.rows:
        matched_idx = next(
            (
                i
                for i, t in enumerate(target_rows)
                if t["date_key"] in allowed_dks
                and t["site_key"] == s["site_key"]
                and t["event_timestamp_utc"] == s["event_timestamp_utc"]
                and t["equipment_key"] == s["equipment_key"]
            ),
            None,
        )
        if matched_idx is not None:
            target_rows[matched_idx] = dict(s)
        else:
            target_rows.append(dict(s))

    # Zero duplicate keys and 20200722 + late 20200724 rows remain untouched; bad 20200723 row replaced with NULLs
    keys = [(r["site_key"], r["equipment_key"], r["event_timestamp_utc"]) for r in target_rows]
    assert len(keys) == len(set(keys)) == 5
    repaired = next(r for r in target_rows if r["event_timestamp_utc"] == "2020-07-23T16:38:08Z")
    assert repaired["ac_power_kw"] is None and repaired["energy_kwh"] is None


def test_lineage_partition_scoped_write_preserves_unrelated_historical_partitions():
    """Verify incremental lineage write deletes/replaces only target_date_keys and preserves unrelated partitions."""
    table_path = "s3://solar-fleet-data-prod-213d3bb7/gold/lineage/bridge/"
    delta_store: Dict[str, List[Dict[str, Any]]] = {
        table_path: [
            {"date_key": 20200722, "metric_name": "DAILY_ACTUAL_ENERGY_KWH", "source_business_key": "2105#2020-07-22"},
            {"date_key": 20200723, "metric_name": "DAILY_ACTUAL_ENERGY_KWH", "source_business_key": "2105#2020-07-23T16:38:08Z_stale"},
            {"date_key": 20200724, "metric_name": "DAILY_ACTUAL_ENERGY_KWH", "source_business_key": "2105#2020-07-24"},
        ]
    }

    class _FakeDeltaTable:
        def __init__(self, path):
            self.path = path

        @staticmethod
        def isDeltaTable(_spark, path):
            return path in delta_store

        @staticmethod
        def forPath(_spark, path):
            return _FakeDeltaTable(path)

        def delete(self, pred: str):
            # Support `date_key = X` or `date_key IN (X, Y)`
            dks = {int(num) for num in pred.replace("IN", "").replace("=", "").replace("(", "").replace(")", "").replace(",", " ").split() if num.isdigit()}
            delta_store[self.path] = [r for r in delta_store[self.path] if r["date_key"] not in dks]

    # Case 1: 2026-11-11 empty PVDAQ lineage run MUST NOT wipe 20200722..20200724!
    write_lineage_delta_partition_scoped(
        spark=SimpleNamespace(),
        combined_lineage=_FakeSparkDF([], store=delta_store),
        target_lineage_path=table_path,
        target_date_keys=[20261111],
        delta_table_cls=_FakeDeltaTable,
        f_module=_FakeF,
    )
    assert [r["date_key"] for r in delta_store[table_path]] == [20200722, 20200723, 20200724]

    # Case 2: Repaired 20200723 lineage run replaces ONLY date_key=20200723 and preserves 20200722 & 20200724
    new_20200723_df = _FakeSparkDF(
        [
            {"date_key": 20200723, "metric_name": "DAILY_ACTUAL_ENERGY_KWH", "source_business_key": "2105#valid_only"},
            {"date_key": 20200722, "metric_name": "OUT_OF_SCOPE", "source_business_key": "should_be_filtered"},
        ],
        store=delta_store,
    )
    write_lineage_delta_partition_scoped(
        spark=SimpleNamespace(),
        combined_lineage=new_20200723_df,
        target_lineage_path=table_path,
        target_date_keys=[20200723],
        delta_table_cls=_FakeDeltaTable,
        f_module=_FakeF,
    )
    rows_22 = [r for r in delta_store[table_path] if r["date_key"] == 20200722]
    rows_23 = [r for r in delta_store[table_path] if r["date_key"] == 20200723]
    rows_24 = [r for r in delta_store[table_path] if r["date_key"] == 20200724]
    assert len(rows_22) == 1 and rows_22[0]["metric_name"] == "DAILY_ACTUAL_ENERGY_KWH"
    assert len(rows_23) == 1 and rows_23[0]["source_business_key"] == "2105#valid_only"
    assert len(rows_24) == 1


def test_scripts_preserve_weather_silver_fixes_and_avoid_replace_where():
    """Confirm 09 keeps weather publish fix, 10/11 avoid replaceWhere & wire target_date_keys, lineage uses atomic replaceWhere/delete, and 05 keeps sanitization."""
    src09 = (PROJECT_ROOT / "glue" / "gold" / "09_gold_generation.py").read_text(encoding="utf-8")
    src10 = (PROJECT_ROOT / "glue" / "gold" / "10_gold_energy_loss.py").read_text(encoding="utf-8")
    src11 = (PROJECT_ROOT / "glue" / "gold" / "11_gold_daily_metrics.py").read_text(encoding="utf-8")
    src_lin = (PROJECT_ROOT / "glue" / "utils" / "lineage.py").read_text(encoding="utf-8")
    src05 = (PROJECT_ROOT / "glue" / "silver" / "05_silver_standardize.py").read_text(encoding="utf-8")
    for s in (src09, src10, src11, src_lin, src05):
        ast.parse(s)

    assert "resolve_weather_publish_dataframe" in src09
    assert "align_generation_to_target_date_keys(fact_gen, lookback_win)" in src09
    assert "target_date_keys=target_date_keys" in src11
    assert "replaceWhere" not in src10, "10_gold_energy_loss must avoid replaceWhere (uses Delta MERGE)"
    assert "replaceWhere" not in src11, "11_gold_daily_metrics must avoid replaceWhere (uses Delta MERGE)"
    assert "replaceWhere" in src_lin, "lineage must use atomic replaceWhere for non-empty scoped replacement"
    assert "dt_cls.forPath(spark, target_lineage_path).delete(dk_pred)" in src_lin, "lineage must use atomic delete for empty scoped output"
    assert "INVALID_POWER" in src05 and "NEGATIVE_AC_POWER" in src05
