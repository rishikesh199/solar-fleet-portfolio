"""Spark AQE tuning, size-checked broadcast joins, lookback window pruning, and concurrency locks."""
import logging
from contextlib import contextmanager
from datetime import date, datetime, timedelta, timezone
from typing import Any, Dict, Generator, Iterable, List, Optional, Sequence, Tuple

logger = logging.getLogger(__name__)

DEFAULT_AUTO_BROADCAST_BYTES = 64 * 1024 * 1024  # 64 MB


def apply_aqe_runtime_config(
    spark: Any,
    shuffle_partitions: Optional[int] = None,
    auto_broadcast_bytes: int = DEFAULT_AUTO_BROADCAST_BYTES,
) -> Dict[str, str]:
    """Configure Adaptive Query Execution and skew-join optimizations on an active SparkSession."""
    settings: Dict[str, str] = {
        "spark.sql.adaptive.enabled": "true",
        "spark.sql.adaptive.coalescePartitions.enabled": "true",
        "spark.sql.adaptive.skewJoin.enabled": "true",
        "spark.sql.adaptive.localShuffleReader.enabled": "true",
        "spark.sql.autoBroadcastJoinThreshold": str(int(auto_broadcast_bytes)),
    }
    if shuffle_partitions is not None and int(shuffle_partitions) > 0:
        settings["spark.sql.shuffle.partitions"] = str(int(shuffle_partitions))

    conf = getattr(spark, "conf", None)
    if conf is not None:
        for k, v in settings.items():
            conf.set(k, v)
    logger.info(f"Applied AQE runtime configuration: {settings}")
    return settings


def should_broadcast_dataframe(
    df_dim: Any,
    threshold_rows: int = 50_000,
    max_bytes: int = DEFAULT_AUTO_BROADCAST_BYTES,
) -> Tuple[bool, str]:
    """Determine safely whether a dimension/lookup DataFrame fits inside broadcast memory budget.

    Prevents blind F.broadcast() OOMs when an upstream table grows unexpectedly:
    1. Inspects Catalyst optimizedPlan stats sizeInBytes if positive & finite.
    2. Falls back to bounded .limit(threshold_rows + 1).count() row check.
    """
    try:
        jdf = getattr(df_dim, "_jdf", None)
        if jdf is not None:
            stats = jdf.queryExecution().optimizedPlan().stats()
            size_bytes = int(stats.sizeInBytes())
            # Catalyst uses very large sentinel values (e.g. BigInt max) when unknown
            if 0 < size_bytes < (1 << 50):
                within_budget = size_bytes <= max_bytes
                return within_budget, f"catalyst_size_bytes={size_bytes},max_bytes={max_bytes}"
    except Exception:
        pass

    try:
        sampled_rows = int(df_dim.limit(threshold_rows + 1).count())
        within_budget = sampled_rows <= threshold_rows
        return within_budget, f"bounded_row_count={sampled_rows},threshold={threshold_rows}"
    except Exception as exc:
        return False, f"fallback_sort_merge:{exc}"


def conditional_broadcast(
    df_dim: Any,
    f_module: Any,
    threshold_rows: int = 50_000,
    max_bytes: int = DEFAULT_AUTO_BROADCAST_BYTES,
    label: str = "dimension",
) -> Tuple[Any, bool, str]:
    """Wrap df_dim with F.broadcast() only after passing size/row budget check."""
    ok, reason = should_broadcast_dataframe(
        df_dim,
        threshold_rows=threshold_rows,
        max_bytes=max_bytes,
    )
    if ok:
        logger.info(f"Conditional broadcast ENABLED for {label} ({reason})")
        return f_module.broadcast(df_dim), True, reason
    logger.info(f"Conditional broadcast SKIPPED for {label}; falling back to AQE join ({reason})")
    return df_dim, False, reason


def _parse_date(run_date: str) -> date:
    clean = str(run_date).strip()
    if len(clean) == 8 and clean.isdigit():
        return datetime.strptime(clean, "%Y%m%d").date()
    return datetime.strptime(clean[:10], "%Y-%m-%d").date()


def compute_lookback_window(
    run_date: str,
    lookback_days: int = 3,
    boundary_pad_days: int = 1,
) -> Dict[str, Any]:
    """Compute multi-day incremental lookback dates plus a seed pad day for Window.lag() boundaries.

    Example for run_date='2026-11-01', lookback_days=3, boundary_pad_days=1:
    - target_start_date = 2026-10-30, target_end_date = 2026-11-01 (captures late arrivals + daily re-aggregation)
    - seed_start_date = 2026-10-29 (1-day prior read ensures midnight lag() at 2026-10-30 00:00 is valid, not NULL)
    """
    if lookback_days < 1:
        raise ValueError("lookback_days must be >= 1")
    if boundary_pad_days < 0:
        raise ValueError("boundary_pad_days must be >= 0")

    end_d = _parse_date(run_date)
    start_d = end_d - timedelta(days=lookback_days - 1)
    seed_start_d = start_d - timedelta(days=boundary_pad_days)

    target_dates = [start_d + timedelta(days=i) for i in range(lookback_days)]
    seed_dates = [seed_start_d + timedelta(days=i) for i in range(lookback_days + boundary_pad_days)]

    return {
        "target_start_date": start_d.isoformat(),
        "target_end_date": end_d.isoformat(),
        "seed_start_date": seed_start_d.isoformat(),
        "seed_start_utc": f"{seed_start_d.isoformat()}T00:00:00Z",
        "target_start_utc": f"{start_d.isoformat()}T00:00:00Z",
        "target_end_exclusive_utc": f"{(end_d + timedelta(days=1)).isoformat()}T00:00:00Z",
        "target_date_keys": [int(d.strftime("%Y%m%d")) for d in target_dates],
        "seed_date_keys": [int(d.strftime("%Y%m%d")) for d in seed_dates],
        "target_years": sorted({d.year for d in seed_dates}),
    }


def build_partition_merge_predicate(
    date_keys: Sequence[int],
    key_columns: Sequence[str],
    target_alias: str = "target",
    source_alias: str = "source",
) -> str:
    """Build partition-pruned Delta MERGE predicate over a multi-day lookback window without replaceWhere."""
    key_clauses = " AND ".join(f"{target_alias}.{k} = {source_alias}.{k}" for k in key_columns)
    unique_dk = sorted({int(dk) for dk in date_keys})
    if not unique_dk:
        return key_clauses
    if len(unique_dk) == 1:
        return f"{target_alias}.date_key = {unique_dk[0]} AND {key_clauses}"
    csv = ", ".join(str(dk) for dk in unique_dk)
    return f"{target_alias}.date_key IN ({csv}) AND {key_clauses}"


def compute_window_lag_with_boundary_seed(
    records: Iterable[Dict[str, Any]],
    run_date: str,
    lookback_days: int = 1,
    boundary_pad_days: int = 1,
) -> List[Dict[str, Any]]:
    """Reference lag() computation preserving equipment midnight continuity via prior seed day.

    Reads seed window [target_start - boundary_pad_days, run_date], computes equipment-ordered
    delta_hours and cumulative meter delta_kwh, and returns only rows inside [target_start, run_date].
    """
    win = compute_lookback_window(
        run_date=run_date,
        lookback_days=lookback_days,
        boundary_pad_days=boundary_pad_days,
    )
    seed_start = datetime.fromisoformat(win["seed_start_utc"].replace("Z", "+00:00"))
    target_start = datetime.fromisoformat(win["target_start_utc"].replace("Z", "+00:00"))
    target_end_excl = datetime.fromisoformat(win["target_end_exclusive_utc"].replace("Z", "+00:00"))

    by_equip: Dict[str, List[Tuple[datetime, Dict[str, Any]]]] = {}
    for row in records:
        ts_raw = str(row["event_timestamp_utc"]).replace("Z", "+00:00")
        ts = datetime.fromisoformat(ts_raw)
        if ts.tzinfo is None:
            ts = ts.replace(tzinfo=timezone.utc)
        if seed_start <= ts < target_end_excl:
            by_equip.setdefault(str(row["equipment_id"]), []).append((ts, row))

    output: List[Dict[str, Any]] = []
    for eq_id, items in sorted(by_equip.items()):
        items.sort(key=lambda pair: pair[0])
        prev_ts: Optional[datetime] = None
        prev_meter: Optional[float] = None
        for ts, row in items:
            delta_hours = ((ts - prev_ts).total_seconds() / 3600.0) if prev_ts is not None else None
            meter = row.get("meter_kwh")
            meter_delta = (float(meter) - prev_meter) if (meter is not None and prev_meter is not None) else None
            energy_kwh = row.get("energy_kwh")
            if energy_kwh is None and meter_delta is not None and meter_delta >= 0:
                energy_kwh = round(meter_delta, 6)
            elif energy_kwh is None and row.get("ac_power_kw") is not None and delta_hours is not None and 0 < delta_hours <= 2.0:
                energy_kwh = round(float(row["ac_power_kw"]) * delta_hours, 6)

            if target_start <= ts < target_end_excl:
                enriched = dict(row)
                enriched["delta_hours"] = round(delta_hours, 6) if delta_hours is not None else None
                enriched["meter_delta"] = round(meter_delta, 6) if meter_delta is not None else None
                enriched["energy_kwh"] = energy_kwh
                output.append(enriched)

            prev_ts = ts
            prev_meter = float(meter) if meter is not None else prev_meter

    return output


def measure_optimization_telemetry(
    before: Dict[str, float],
    after: Dict[str, float],
) -> Dict[str, Any]:
    """Compute measured before-vs-after Spark optimization reductions without unverified estimates."""
    def _pct_delta(b_val: float, a_val: float) -> float:
        if b_val <= 0:
            return 0.0
        return round(((b_val - a_val) / b_val) * 100.0, 2)

    b_shuf = float(before.get("shuffle_write_bytes", 0.0))
    a_shuf = float(after.get("shuffle_write_bytes", 0.0))
    b_disk = float(before.get("disk_spill_bytes", 0.0))
    a_disk = float(after.get("disk_spill_bytes", 0.0))
    b_runtime = float(before.get("duration_seconds", 0.0))
    a_runtime = float(after.get("duration_seconds", 0.0))
    b_scans = float(before.get("table_scans", 0.0))
    a_scans = float(after.get("table_scans", 0.0))

    return {
        "shuffle_write_reduction_pct": _pct_delta(b_shuf, a_shuf),
        "disk_spill_reduction_pct": _pct_delta(b_disk, a_disk),
        "duration_reduction_pct": _pct_delta(b_runtime, a_runtime),
        "table_scan_reduction_pct": _pct_delta(b_scans, a_scans),
        "before": dict(before),
        "after": dict(after),
    }


@contextmanager
def acquire_same_date_run_lock(
    control: Any,
    environment: str,
    run_date: str,
    scope_name: str,
    owner_id: str,
    lease_duration_seconds: int = 1800,
) -> Generator[str, None, None]:
    """Acquire an exclusive per-date/per-scope distributed lock to prevent same-date concurrent races."""
    lock_scope = f"run_date#{environment}#{run_date}#{scope_name}"
    with control.distributed_lock(
        lock_scope=lock_scope,
        owner_id=owner_id,
        execution_id=owner_id,
        lease_duration_seconds=lease_duration_seconds,
        fail_fast=True,
    ) as token:
        yield token
