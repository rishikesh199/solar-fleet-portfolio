"""Focused regression tests for PVDAQ Silver sanitization (glue/silver/05_silver_standardize.py).

NOTE ON EXECUTION RUNTIME:
Local `.venv` does not include PySpark or Delta Engine (`pyspark` / `delta` absent).
These tests execute the real production `standardize_pvdaq(df)` function using an
in-memory Python PySpark Column/Window shim and a Python Delta MERGE key simulator,
paired with `glue.dq.dq_rules.evaluate_records_single_pass`. Real Glue/Spark/Delta
execution happens only during an approved AWS Glue run or Docker container test.
"""
from __future__ import annotations

import ast
import importlib
import math
import re
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Callable, Dict, List, Optional, Tuple

import pytest

from glue.dq.dq_rules import get_dq_rules, evaluate_records_single_pass

std_mod = importlib.import_module("glue.silver.05_silver_standardize")
PROJECT_ROOT = Path(__file__).resolve().parents[2]


def _parse_ts(val: Any) -> Optional[datetime]:
    if isinstance(val, datetime):
        return val if val.tzinfo else val.replace(tzinfo=timezone.utc)
    if not val or not isinstance(val, str):
        return None
    s = val.strip()
    if s.endswith("Z"):
        try:
            return datetime.fromisoformat(s.replace("Z", "+00:00"))
        except ValueError:
            pass
    for fmt in ("%Y-%m-%dT%H:%M:%S%z", "%Y-%m-%d %H:%M:%S", "%m/%d/%Y %H:%M:%S", "%Y-%m-%dT%H:%M:%S"):
        try:
            dt = datetime.strptime(s, fmt)
            return dt if dt.tzinfo else dt.replace(tzinfo=timezone.utc)
        except ValueError:
            continue
    return None


class _Expr:
    def __init__(self, fn: Callable[[List[Dict[str, Any]], int], Any]):
        self.fn = fn

    def __call__(self, rows: List[Dict[str, Any]], idx: int) -> Any:
        return self.fn(rows, idx)

    @staticmethod
    def _wrap(other: Any) -> "_Expr":
        return other if isinstance(other, _Expr) else _Expr(lambda _r, _i, v=other: v)

    def _binop(self, other: Any, op: Callable[[Any, Any], Any], sql_null_propagate: bool = True) -> "_Expr":
        o = self._wrap(other)

        def _eval(rows: List[Dict[str, Any]], idx: int) -> Any:
            a = self.fn(rows, idx)
            b = o.fn(rows, idx)
            if sql_null_propagate and (a is None or b is None):
                return None
            return op(a, b)

        return _Expr(_eval)

    def __gt__(self, other: Any) -> "_Expr":
        return self._binop(other, lambda a, b: a > b)

    def __ge__(self, other: Any) -> "_Expr":
        return self._binop(other, lambda a, b: a >= b)

    def __lt__(self, other: Any) -> "_Expr":
        return self._binop(other, lambda a, b: a < b)

    def __le__(self, other: Any) -> "_Expr":
        return self._binop(other, lambda a, b: a <= b)

    def __eq__(self, other: Any) -> Any:
        return self._binop(other, lambda a, b: a == b)

    def __ne__(self, other: Any) -> Any:
        return self._binop(other, lambda a, b: a != b)

    def __sub__(self, other: Any) -> "_Expr":
        return self._binop(other, lambda a, b: a - b)

    def __add__(self, other: Any) -> "_Expr":
        return self._binop(other, lambda a, b: a + b)

    def __mul__(self, other: Any) -> "_Expr":
        return self._binop(other, lambda a, b: a * b)

    def __truediv__(self, other: Any) -> "_Expr":
        return self._binop(other, lambda a, b: None if b == 0 else a / b)

    def __and__(self, other: Any) -> "_Expr":
        o = self._wrap(other)

        def _eval(rows: List[Dict[str, Any]], idx: int) -> Optional[bool]:
            a = self.fn(rows, idx)
            if a is False:
                return False
            b = o.fn(rows, idx)
            if b is False:
                return False
            if a is None or b is None:
                return None
            return bool(a) and bool(b)

        return _Expr(_eval)

    def __or__(self, other: Any) -> "_Expr":
        o = self._wrap(other)

        def _eval(rows: List[Dict[str, Any]], idx: int) -> Optional[bool]:
            a = self.fn(rows, idx)
            if a is True:
                return True
            b = o.fn(rows, idx)
            if b is True:
                return True
            if a is None or b is None:
                return None
            return bool(a) or bool(b)

        return _Expr(_eval)

    def __invert__(self) -> "_Expr":
        def _eval(rows: List[Dict[str, Any]], idx: int) -> Optional[bool]:
            a = self.fn(rows, idx)
            return None if a is None else (not bool(a))

        return _Expr(_eval)

    def isNull(self) -> "_Expr":
        return _Expr(lambda rows, idx: self.fn(rows, idx) is None)

    def isNotNull(self) -> "_Expr":
        return _Expr(lambda rows, idx: self.fn(rows, idx) is not None)

    def cast(self, dtype: str) -> "_Expr":
        def _eval(rows: List[Dict[str, Any]], idx: int) -> Any:
            val = self.fn(rows, idx)
            if val is None:
                return None
            dt = dtype.lower()
            if dt == "double":
                return float(val)
            if dt == "long":
                if isinstance(val, datetime):
                    return int(val.timestamp())
                return int(val)
            if dt == "string":
                return str(val)
            return val

        return _Expr(_eval)

    def rlike(self, pattern: str) -> "_Expr":
        def _eval(rows: List[Dict[str, Any]], idx: int) -> Optional[bool]:
            val = self.fn(rows, idx)
            return None if val is None else bool(re.search(pattern, str(val)))

        return _Expr(_eval)

    def over(self, window_spec: "_WindowSpec") -> "_Expr":
        # Support F.lag(...).over(w) attached via _lag_args
        lag_expr, offset = getattr(self, "_lag_args")

        def _eval(rows: List[Dict[str, Any]], idx: int) -> Any:
            cur = rows[idx]
            part_key = tuple(cur.get(c) for c in window_spec.partition_cols)
            peers = [
                (i, r)
                for i, r in enumerate(rows)
                if tuple(r.get(c) for c in window_spec.partition_cols) == part_key
            ]
            peers.sort(key=lambda pair: tuple(pair[1].get(c) for c in window_spec.order_cols))
            pos = next(p for p, (orig_i, _) in enumerate(peers) if orig_i == idx)
            target_pos = pos - offset
            if target_pos < 0 or target_pos >= len(peers):
                return None
            prev_orig_idx = peers[target_pos][0]
            return lag_expr.fn(rows, prev_orig_idx)

        return _Expr(_eval)


class _WhenExpr(_Expr):
    def __init__(self, branches: List[Tuple[_Expr, _Expr]], default_expr: Optional[_Expr] = None):
        self.branches = branches
        self.default_expr = default_expr

        def _eval(rows: List[Dict[str, Any]], idx: int) -> Any:
            for cond, val in self.branches:
                if cond.fn(rows, idx) is True:
                    return val.fn(rows, idx)
            if self.default_expr is not None:
                return self.default_expr.fn(rows, idx)
            return None

        super().__init__(_eval)

    def when(self, cond: Any, val: Any) -> "_WhenExpr":
        return _WhenExpr(self.branches + [(_Expr._wrap(cond), _Expr._wrap(val))], self.default_expr)

    def otherwise(self, val: Any) -> "_Expr":
        return _WhenExpr(self.branches, _Expr._wrap(val))


class _WindowSpec:
    def __init__(self, partition_cols: Tuple[str, ...] = (), order_cols: Tuple[str, ...] = ()):
        self.partition_cols = partition_cols
        self.order_cols = order_cols

    def orderBy(self, *cols: str) -> "_WindowSpec":
        return _WindowSpec(self.partition_cols, cols)


class _FakeWindow:
    @staticmethod
    def partitionBy(*cols: str) -> _WindowSpec:
        return _WindowSpec(partition_cols=cols)


class _FakeFunctions:
    @staticmethod
    def col(name: str) -> _Expr:
        return _Expr(lambda rows, idx: rows[idx].get(name))

    @staticmethod
    def lit(val: Any) -> _Expr:
        return _Expr(lambda _rows, _idx, v=val: v)

    @staticmethod
    def when(cond: Any, val: Any) -> _WhenExpr:
        return _WhenExpr([(_Expr._wrap(cond), _Expr._wrap(val))])

    @staticmethod
    def isnan(expr: Any) -> _Expr:
        e = _Expr._wrap(expr)

        def _eval(rows: List[Dict[str, Any]], idx: int) -> bool:
            v = e.fn(rows, idx)
            return isinstance(v, float) and math.isnan(v)

        return _Expr(_eval)

    @staticmethod
    def coalesce(*exprs: Any) -> _Expr:
        wrapped = [_Expr._wrap(e) for e in exprs]

        def _eval(rows: List[Dict[str, Any]], idx: int) -> Any:
            for w in wrapped:
                v = w.fn(rows, idx)
                if v is not None:
                    return v
            return None

        return _Expr(_eval)

    @staticmethod
    def greatest(*exprs: Any) -> _Expr:
        wrapped = [_Expr._wrap(e) for e in exprs]

        def _eval(rows: List[Dict[str, Any]], idx: int) -> Any:
            vals = [w.fn(rows, idx) for w in wrapped]
            non_null = [v for v in vals if v is not None]
            return max(non_null) if non_null else None

        return _Expr(_eval)

    @staticmethod
    def lower(expr: Any) -> _Expr:
        e = _Expr._wrap(expr)
        return _Expr(lambda rows, idx: None if e.fn(rows, idx) is None else str(e.fn(rows, idx)).lower())

    @staticmethod
    def trim(expr: Any) -> _Expr:
        e = _Expr._wrap(expr)
        return _Expr(lambda rows, idx: None if e.fn(rows, idx) is None else str(e.fn(rows, idx)).strip())

    @staticmethod
    def concat(*exprs: Any) -> _Expr:
        wrapped = [_Expr._wrap(e) for e in exprs]

        def _eval(rows: List[Dict[str, Any]], idx: int) -> Optional[str]:
            parts = [w.fn(rows, idx) for w in wrapped]
            if any(p is None for p in parts):
                return None
            return "".join(str(p) for p in parts)

        return _Expr(_eval)

    @staticmethod
    def regexp_extract(expr: Any, pattern: str, group_idx: int) -> _Expr:
        e = _Expr._wrap(expr)

        def _eval(rows: List[Dict[str, Any]], idx: int) -> str:
            v = e.fn(rows, idx)
            if v is None:
                return ""
            m = re.search(pattern, str(v))
            return m.group(group_idx) if m else ""

        return _Expr(_eval)

    @staticmethod
    def to_timestamp(expr: Any, fmt: Optional[str] = None) -> _Expr:
        e = _Expr._wrap(expr)

        def _eval(rows: List[Dict[str, Any]], idx: int) -> Optional[datetime]:
            v = e.fn(rows, idx)
            if v is None:
                return None
            if fmt is not None:
                py_fmt = fmt.replace("yyyy", "%Y").replace("MM", "%m").replace("dd", "%d").replace("HH", "%H").replace("mm", "%M").replace("ss", "%S")
                try:
                    return datetime.strptime(str(v), py_fmt).replace(tzinfo=timezone.utc)
                except ValueError:
                    return None
            return _parse_ts(v)

        return _Expr(_eval)

    @staticmethod
    def lag(col_or_expr: Any, offset: int = 1) -> _Expr:
        expr = _Expr.col(col_or_expr) if False else (col_or_expr if isinstance(col_or_expr, _Expr) else _FakeFunctions.col(col_or_expr))
        placeholder = _Expr(lambda _r, _i: None)
        placeholder._lag_args = (expr, offset)  # type: ignore[attr-defined]
        return placeholder


class _FakeDataFrame:
    def __init__(self, rows: List[Dict[str, Any]], columns: Optional[List[str]] = None):
        self.rows = [dict(r) for r in rows]
        self.columns = list(columns) if columns is not None else (list(rows[0].keys()) if rows else [])

    def withColumn(self, name: str, expr: _Expr) -> "_FakeDataFrame":
        new_rows = []
        for idx, row in enumerate(self.rows):
            updated = dict(row)
            updated[name] = expr(self.rows, idx)
            new_rows.append(updated)
        new_cols = list(self.columns)
        if name not in new_cols:
            new_cols.append(name)
        return _FakeDataFrame(new_rows, new_cols)

    def select(self, *cols: str) -> "_FakeDataFrame":
        return _FakeDataFrame([{c: r.get(c) for c in cols} for r in self.rows], list(cols))


@pytest.fixture
def patched_standardize(monkeypatch):
    monkeypatch.setattr(std_mod, "F", _FakeFunctions)
    monkeypatch.setattr(std_mod, "Window", _FakeWindow)
    return std_mod.standardize_pvdaq


def _dq_eval(rows: List[Dict[str, Any]]) -> Dict[str, Any]:
    serializable = [
        {
            k: (v.isoformat() if isinstance(v, datetime) else v)
            for k, v in r.items()
        }
        for r in rows
    ]
    return evaluate_records_single_pass(serializable, source="pvdaq", layer="silver")


def test_extreme_negative_power_sanitized_preserves_flags_and_passes_dq(patched_standardize):
    """Exact 2020-07-23T16:38:08Z quarantined defect sanitizes to NULL (not 0.0), preserves METER_RESET flag & Bronze raw value, and passes Error DQ."""
    bronze_rows = [
        {
            "system_id": "2105",
            "equipment_id": "2105_inv05",
            "raw_timestamp": "2020-07-23T16:38:07Z",
            "raw_ac_power": 12.0,
            "raw_energy": 500.0,
            "ambient_temp": 29.0,
            "module_temp": 48.0,
            "_file_name": "2105_inv05_data.csv",
        },
        {
            "system_id": "2105",
            "equipment_id": "2105_inv05",
            "raw_timestamp": "2020-07-23T16:38:08Z",
            "raw_ac_power": -3.29637e+25,
            "raw_energy": 10.0,  # meter_delta = -490.0 -> METER_RESET + invalid negative power
            "ambient_temp": 29.5,
            "module_temp": 49.9055,
            "_file_name": "2105_inv05_data.csv",
        },
    ]
    out_rows = patched_standardize(_FakeDataFrame(bronze_rows)).rows
    assert bronze_rows[1]["raw_ac_power"] == -3.29637e+25  # Raw Bronze provenance untouched

    bad_fixed = out_rows[1]
    assert bad_fixed["site_id"] == "2105"
    assert bad_fixed["equipment_id"] == "2105_inv05"
    assert bad_fixed["ac_power_kw"] is None
    assert bad_fixed["energy_kwh"] is None  # Must NOT become -9.15658e+21 or silently turn into 0.0
    assert bad_fixed["energy_derivation_method"] == "INVALID_POWER"
    assert bad_fixed["data_quality_flag"] == "METER_RESET|NEGATIVE_AC_POWER"
    assert "METER_RESET" in bad_fixed["data_quality_flag"]
    assert bad_fixed["is_daytime"] is False
    assert bad_fixed["module_temp_c"] == 49.9055
    assert bad_fixed["source_system"] == "pvdaq"

    dq_report = _dq_eval(out_rows)
    assert dq_report["passed"] is True
    assert dq_report["quarantined_count"] == 0


def test_valid_zero_and_positive_power_preserved(patched_standardize):
    """Valid nighttime 0.0 kW and daytime >0 W/kW readings retain exact power and integrated energy."""
    bronze_rows = [
        {
            "system_id": "2105",
            "equipment_id": "2105_inv01",
            "raw_timestamp": "2020-07-23T10:00:00Z",
            "raw_ac_power": 0.0,
            "raw_energy": None,
            "_file_name": "2105_inv01_data.csv",
        },
        {
            "system_id": "2105",
            "equipment_id": "2105_inv01",
            "raw_timestamp": "2020-07-23T10:15:00Z",
            "raw_ac_power": 80000.0,  # 80,000 W -> 80.0 kW; 0.25h -> 20.0 kWh
            "raw_energy": None,
            "_file_name": "2105_inv01_data.csv",
        },
    ]
    out_rows = patched_standardize(_FakeDataFrame(bronze_rows)).rows
    assert out_rows[0]["ac_power_kw"] == 0.0
    assert out_rows[0]["energy_kwh"] == 0.0
    assert out_rows[0]["is_daytime"] is False
    assert out_rows[0]["data_quality_flag"] == "VALID"

    assert out_rows[1]["ac_power_kw"] == 80.0
    assert out_rows[1]["energy_kwh"] == pytest.approx(20.0)
    assert out_rows[1]["energy_derivation_method"] == "POWER_INTEGRATION"
    assert out_rows[1]["is_daytime"] is True
    assert out_rows[1]["data_quality_flag"] == "VALID"


def test_invalid_power_with_and_without_valid_meter_delta_and_non_finite(patched_standardize):
    """Invalid power preserves valid METER_DELTA energy when available, and yields NULL (not 0.0) otherwise."""
    bronze_rows = [
        {
            "system_id": "2105",
            "equipment_id": "2105_inv02",
            "raw_timestamp": "2020-07-23T12:00:00Z",
            "raw_ac_power": 50.0,
            "raw_energy": 1000.0,
            "_file_name": "2105_inv02_data.csv",
        },
        {
            "system_id": "2105",
            "equipment_id": "2105_inv02",
            "raw_timestamp": "2020-07-23T12:15:00Z",
            "raw_ac_power": -0.05,  # negative standby / DQ-disallowed power WITH valid meter_delta = +12.5 kWh
            "raw_energy": 1012.5,
            "_file_name": "2105_inv02_data.csv",
        },
        {
            "system_id": "2105",
            "equipment_id": "2105_inv02",
            "raw_timestamp": "2020-07-23T12:30:00Z",
            "raw_ac_power": -100.0,  # negative power WITHOUT valid meter progression
            "raw_energy": None,
            "_file_name": "2105_inv02_data.csv",
        },
        {
            "system_id": "2105",
            "equipment_id": "2105_inv02",
            "raw_timestamp": "2020-07-23T12:45:00Z",
            "raw_ac_power": float("nan"),  # non-finite power WITHOUT meter progression
            "raw_energy": None,
            "_file_name": "2105_inv02_data.csv",
        },
    ]
    out_rows = patched_standardize(_FakeDataFrame(bronze_rows)).rows

    # With valid meter_delta
    assert out_rows[1]["ac_power_kw"] is None
    assert out_rows[1]["energy_kwh"] == pytest.approx(12.5)
    assert out_rows[1]["energy_derivation_method"] == "METER_DELTA"
    assert out_rows[1]["data_quality_flag"] == "NEGATIVE_AC_POWER"

    # Negative without meter_delta -> energy_kwh is None (not 0.0)
    assert out_rows[2]["ac_power_kw"] is None
    assert out_rows[2]["energy_kwh"] is None
    assert out_rows[2]["energy_derivation_method"] == "INVALID_POWER"
    assert out_rows[2]["data_quality_flag"] == "NEGATIVE_AC_POWER"

    # Non-finite NaN without meter_delta -> both NULL, flagged NON_FINITE_AC_POWER
    assert out_rows[3]["ac_power_kw"] is None
    assert out_rows[3]["energy_kwh"] is None
    assert out_rows[3]["energy_derivation_method"] == "INVALID_POWER"
    assert out_rows[3]["data_quality_flag"] == "NON_FINITE_AC_POWER"

    dq_report = _dq_eval(out_rows)
    assert dq_report["passed"] is True
    assert dq_report["quarantined_count"] == 0


def test_existing_reset_and_missing_power_behavior_preserved(patched_standardize):
    """Legitimately missing NULL power and valid-power METER_RESET preserve prior standardization semantics."""
    bronze_rows = [
        {
            "system_id": "2105",
            "equipment_id": "2105_inv03",
            "raw_timestamp": "2020-07-23T13:00:00Z",
            "raw_ac_power": None,  # missing power on first interval
            "raw_energy": 500.0,
            "_file_name": "2105_inv03_data.csv",
        },
        {
            "system_id": "2105",
            "equipment_id": "2105_inv03",
            "raw_timestamp": "2020-07-23T13:15:00Z",
            "raw_ac_power": 40.0,  # valid power during meter rollover (500 -> 10)
            "raw_energy": 10.0,
            "_file_name": "2105_inv03_data.csv",
        },
        {
            "system_id": "2105",
            "equipment_id": "2105_inv03",
            "raw_timestamp": "2020-07-23T13:30:00Z",
            "raw_ac_power": None,  # missing power without meter
            "raw_energy": None,
            "_file_name": "2105_inv03_data.csv",
        },
    ]
    out_rows = patched_standardize(_FakeDataFrame(bronze_rows)).rows

    assert out_rows[0]["ac_power_kw"] is None
    assert out_rows[0]["energy_kwh"] == 0.0
    assert out_rows[0]["energy_derivation_method"] == "REPORTED"
    assert out_rows[0]["data_quality_flag"] == "VALID"

    assert out_rows[1]["ac_power_kw"] == 40.0
    assert out_rows[1]["energy_kwh"] == pytest.approx(10.0)
    assert out_rows[1]["energy_derivation_method"] == "POWER_INTEGRATION"
    assert out_rows[1]["data_quality_flag"] == "METER_RESET"

    assert out_rows[2]["ac_power_kw"] is None
    assert out_rows[2]["energy_kwh"] == 0.0
    assert out_rows[2]["energy_derivation_method"] == "POWER_INTEGRATION"
    assert out_rows[2]["data_quality_flag"] == "VALID"


def test_merge_replaces_existing_bad_silver_row_with_corrected_nulls(patched_standardize):
    """Simulated Delta MERGE using 05_silver_standardize's exact key predicate replaces bad row in place with NULLs."""
    script_src = (PROJECT_ROOT / "glue" / "silver" / "05_silver_standardize.py").read_text(encoding="utf-8")
    ast.parse(script_src)
    assert "t.year IN ({years_csv}) AND t.site_id = s.site_id AND t.equipment_id = s.equipment_id AND t.event_timestamp_utc = s.event_timestamp_utc" in script_src
    assert ".whenMatchedUpdateAll().whenNotMatchedInsertAll().execute()" in script_src

    target_ts = datetime(2020, 7, 23, 16, 38, 8, tzinfo=timezone.utc)
    existing_silver = {
        (2020, "2105", "2105_inv05", target_ts): {
            "year": 2020,
            "month": 7,
            "site_id": "2105",
            "system_id": "2105",
            "equipment_id": "2105_inv05",
            "event_timestamp_utc": target_ts,
            "ac_power_kw": -3.29637e+25,
            "dc_power_kw": None,
            "energy_kwh": -9.156583333333333e+21,
            "energy_derivation_method": "POWER_INTEGRATION",
            "data_quality_flag": "METER_RESET",
            "source_system": "pvdaq",
        }
    }
    before_dq = _dq_eval(list(existing_silver.values()))
    assert before_dq["passed"] is False
    assert set(before_dq["failing_error_rules"]) == {"pvdaq_power_non_negative", "pvdaq_energy_non_negative"}
    assert before_dq["quarantined_count"] == 1

    repaired_batch = patched_standardize(_FakeDataFrame([
        {
            "system_id": "2105",
            "equipment_id": "2105_inv05",
            "raw_timestamp": "2020-07-23T16:38:07Z",
            "raw_ac_power": 12.0,
            "raw_energy": 500.0,
            "_file_name": "2105_inv05_data.csv",
        },
        {
            "system_id": "2105",
            "equipment_id": "2105_inv05",
            "raw_timestamp": "2020-07-23T16:38:08Z",
            "raw_ac_power": -3.29637e+25,
            "raw_energy": 10.0,
            "module_temp": 49.9055,
            "_file_name": "2105_inv05_data.csv",
        },
    ])).rows
    for row in repaired_batch:
        row_with_parts = {**row, "year": row["event_timestamp_utc"].year, "month": row["event_timestamp_utc"].month}
        key = (row_with_parts["year"], row_with_parts["site_id"], row_with_parts["equipment_id"], row_with_parts["event_timestamp_utc"])
        existing_silver[key] = row_with_parts

    repaired_target = existing_silver[(2020, "2105", "2105_inv05", target_ts)]
    assert repaired_target["ac_power_kw"] is None
    assert repaired_target["energy_kwh"] is None
    assert repaired_target["data_quality_flag"] == "METER_RESET|NEGATIVE_AC_POWER"
    after_dq = _dq_eval(list(existing_silver.values()))
    assert after_dq["passed"] is True
    assert after_dq["quarantined_count"] == 0


def test_dq_error_rules_not_relaxed():
    """Confirm Silver PVDAQ power and energy non-negative rules remain Error severity."""
    rules = {r.name: r for r in get_dq_rules(source="pvdaq", layer="silver")}
    assert rules["pvdaq_power_non_negative"].severity == "Error"
    assert rules["pvdaq_energy_non_negative"].severity == "Error"
