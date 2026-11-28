from dataclasses import dataclass
from typing import Any, Dict, Iterable, List, Optional, Tuple


@dataclass
class DataQualityRule:
    name: str
    rule_type: str  # e.g., 'Completeness', 'Uniqueness', 'CustomSql'
    expression: str
    severity: str = "Error"  # 'Error' or 'Warning'
    required_columns: Tuple[str, ...] = ()
    description: str = ""


def _normalize_dq_source(source: str, table_name: Optional[str] = None) -> str:
    """Normalize source and table identifiers so EIA 923 and 861M resolve unambiguously."""
    src = (source or "").strip().lower()
    tbl = (table_name or "").strip().lower()
    if tbl in ("eia_retail_rates", "eia_retail_sales") or src in ("eia_retail", "eia_861m", "eia_retail_rates", "eia_retail_sales"):
        return "eia_retail"
    if tbl == "eia_generation" or src in ("eia", "eia_923", "eia_generation"):
        return "eia"
    if tbl == "nsrdb_hourly" or src == "nsrdb":
        return "nsrdb"
    if tbl == "nasa_power_hourly" or src in ("nasa", "nasa_power"):
        return "nasa_power"
    if tbl == "pv_measurements" or src == "pvdaq":
        return "pvdaq"
    return src


_BRONZE_RULES: Dict[str, List[DataQualityRule]] = {
    "pvdaq": [
        DataQualityRule(
            "system_id_not_null",
            "Completeness",
            "system_id IS NOT NULL",
            "Error",
            required_columns=("system_id",),
            description="PVDAQ bronze records must identify a solar system_id.",
        ),
        DataQualityRule(
            "raw_timestamp_not_null",
            "Completeness",
            "raw_timestamp IS NOT NULL",
            "Error",
            required_columns=("raw_timestamp",),
            description="PVDAQ bronze standardized schema requires raw_timestamp.",
        ),
        DataQualityRule(
            "timestamp_not_null",
            "Completeness",
            "timestamp IS NOT NULL",
            "Error",
            required_columns=("timestamp",),
            description="Legacy raw timestamp presence check when column exists.",
        ),
        DataQualityRule(
            "raw_power_positive",
            "CustomSql",
            "raw_ac_power >= 0 OR raw_ac_power IS NULL",
            "Warning",
            required_columns=("raw_ac_power",),
            description="PVDAQ raw AC power must not be negative when present.",
        ),
        DataQualityRule(
            "power_positive",
            "CustomSql",
            "ac_power >= 0 OR ac_power IS NULL",
            "Warning",
            required_columns=("ac_power",),
            description="AC power non-negative warning for pre-standardized schema.",
        ),
    ],
    "nsrdb": [
        DataQualityRule(
            "site_id_not_null",
            "Completeness",
            "site_id IS NOT NULL",
            "Error",
            required_columns=("site_id",),
            description="NSRDB bronze records must be tagged with a canonical site_id.",
        ),
        DataQualityRule(
            "lat_lon_valid",
            "CustomSql",
            "latitude BETWEEN -90 AND 90 AND longitude BETWEEN -180 AND 180",
            "Error",
            required_columns=("latitude", "longitude"),
            description="NSRDB coordinates must fall within valid WGS84 bounds.",
        ),
        DataQualityRule(
            "raw_timestamp_not_null",
            "Completeness",
            "raw_timestamp IS NOT NULL",
            "Error",
            required_columns=("raw_timestamp",),
            description="NSRDB records require ISO raw_timestamp.",
        ),
        DataQualityRule(
            "ghi_physical_bounds",
            "CustomSql",
            "ghi IS NULL OR (ghi >= 0 AND ghi <= 1500)",
            "Error",
            required_columns=("ghi",),
            description="NSRDB GHI must remain within physical solar constant envelope.",
        ),
    ],
    "nasa_power": [
        DataQualityRule(
            "lat_lon_valid",
            "CustomSql",
            "latitude BETWEEN -90 AND 90 AND longitude BETWEEN -180 AND 180",
            "Error",
            required_columns=("latitude", "longitude"),
            description="NASA POWER coordinates must fall within valid WGS84 bounds.",
        ),
        DataQualityRule(
            "raw_timestamp_not_null",
            "Completeness",
            "raw_timestamp IS NOT NULL",
            "Error",
            required_columns=("raw_timestamp",),
            description="NASA POWER hourly records require UTC-normalized raw_timestamp.",
        ),
        DataQualityRule(
            "nasa_irradiance_physics_or_sentinel",
            "CustomSql",
            "allsky_sfc_sw_dwn IS NULL OR allsky_sfc_sw_dwn IN (-999.0, -99.0) OR (allsky_sfc_sw_dwn >= 0 AND allsky_sfc_sw_dwn <= 1500)",
            "Error",
            required_columns=("allsky_sfc_sw_dwn",),
            description="NASA POWER bronze irradiance may only hold physical W/m2 or documented sentinels before Silver cleaning.",
        ),
        DataQualityRule(
            "nasa_temp_physics_or_sentinel",
            "CustomSql",
            "t2m IS NULL OR t2m IN (-999.0, -99.0) OR (t2m BETWEEN -60.0 AND 65.0)",
            "Warning",
            required_columns=("t2m",),
            description="NASA POWER ambient temperature must be within Earth bounds or documented sentinel.",
        ),
    ],
    "eia": [
        DataQualityRule(
            "eia_period_valid",
            "CustomSql",
            "period IS NOT NULL AND LENGTH(period) >= 7",
            "Error",
            required_columns=("period",),
            description="EIA Form 923 records require YYYY-MM period.",
        ),
        DataQualityRule(
            "eia_location_not_null",
            "Completeness",
            "location IS NOT NULL",
            "Error",
            required_columns=("location",),
            description="EIA Form 923 records require state/region location.",
        ),
        DataQualityRule(
            "eia_generation_reasonable",
            "CustomSql",
            "generation IS NULL OR generation >= -1000.0",
            "Warning",
            required_columns=("generation",),
            description="Flag anomalous extreme negative net generation.",
        ),
    ],
    "eia_retail": [
        DataQualityRule(
            "eia_retail_period_valid",
            "CustomSql",
            "period IS NOT NULL AND LENGTH(period) >= 7",
            "Error",
            required_columns=("period",),
            description="EIA 861M retail records require YYYY-MM period.",
        ),
        DataQualityRule(
            "eia_retail_price_non_negative",
            "CustomSql",
            "price IS NULL OR price >= 0",
            "Error",
            required_columns=("price",),
            description="Retail electricity price cannot be negative.",
        ),
    ],
}

_SILVER_RULES: Dict[str, List[DataQualityRule]] = {
    "pvdaq": [
        DataQualityRule(
            "utc_timestamp_valid",
            "Completeness",
            "event_timestamp_utc IS NOT NULL",
            "Error",
            required_columns=("event_timestamp_utc",),
            description="Silver PVDAQ telemetry requires UTC event_timestamp_utc.",
        ),
        DataQualityRule(
            "source_system_valid",
            "CustomSql",
            "source_system IN ('pvdaq', 'nsrdb', 'nasa_power', 'eia', 'eia_861m')",
            "Error",
            required_columns=("source_system",),
            description="Source system lineage tag must belong to approved catalog.",
        ),
        DataQualityRule(
            "site_id_not_null",
            "Completeness",
            "site_id IS NOT NULL",
            "Error",
            required_columns=("site_id",),
            description="PVDAQ Silver rows require site_id.",
        ),
        DataQualityRule(
            "pvdaq_power_non_negative",
            "CustomSql",
            "(ac_power_kw IS NULL OR ac_power_kw >= 0) AND (dc_power_kw IS NULL OR dc_power_kw >= 0)",
            "Error",
            required_columns=("ac_power_kw", "dc_power_kw"),
            description="Standardized AC and DC power must not be negative.",
        ),
        DataQualityRule(
            "pvdaq_energy_non_negative",
            "CustomSql",
            "energy_kwh IS NULL OR energy_kwh >= 0",
            "Error",
            required_columns=("energy_kwh",),
            description="Derived interval energy must be non-negative.",
        ),
        DataQualityRule(
            "pvdaq_poa_irradiance_bounds",
            "CustomSql",
            "poa_irradiance_w_m2 IS NULL OR (poa_irradiance_w_m2 >= 0 AND poa_irradiance_w_m2 <= 1500)",
            "Warning",
            required_columns=("poa_irradiance_w_m2",),
            description="POA irradiance out of typical physical range [0, 1500] W/m2.",
        ),
    ],
    "nsrdb": [
        DataQualityRule(
            "utc_timestamp_valid",
            "Completeness",
            "event_timestamp_utc IS NOT NULL",
            "Error",
            required_columns=("event_timestamp_utc",),
            description="Silver NSRDB weather requires UTC event_timestamp_utc.",
        ),
        DataQualityRule(
            "source_system_valid",
            "CustomSql",
            "source_system = 'nsrdb'",
            "Error",
            required_columns=("source_system",),
            description="NSRDB Silver rows must carry source_system='nsrdb'.",
        ),
        DataQualityRule(
            "nsrdb_lat_lon_valid",
            "CustomSql",
            "latitude BETWEEN -90 AND 90 AND longitude BETWEEN -180 AND 180",
            "Error",
            required_columns=("latitude", "longitude"),
            description="NSRDB coordinates must be valid geographic coordinates.",
        ),
        DataQualityRule(
            "nsrdb_ghi_physical_bounds",
            "CustomSql",
            "ghi_w_m2 IS NULL OR (ghi_w_m2 >= 0 AND ghi_w_m2 <= 1500)",
            "Error",
            required_columns=("ghi_w_m2",),
            description="Silver NSRDB GHI must be within [0, 1500] W/m2.",
        ),
        DataQualityRule(
            "nsrdb_dni_dhi_non_negative",
            "CustomSql",
            "(dni_w_m2 IS NULL OR dni_w_m2 >= 0) AND (dhi_w_m2 IS NULL OR dhi_w_m2 >= 0)",
            "Warning",
            required_columns=("dni_w_m2", "dhi_w_m2"),
            description="DNI and DHI irradiance components cannot be negative.",
        ),
    ],
    "nasa_power": [
        DataQualityRule(
            "utc_timestamp_valid",
            "Completeness",
            "event_timestamp_utc IS NOT NULL",
            "Error",
            required_columns=("event_timestamp_utc",),
            description="Silver NASA POWER records require UTC event_timestamp_utc.",
        ),
        DataQualityRule(
            "source_system_valid",
            "CustomSql",
            "source_system = 'nasa_power'",
            "Error",
            required_columns=("source_system",),
            description="NASA POWER Silver rows must carry source_system='nasa_power'.",
        ),
        DataQualityRule(
            "nasa_lat_lon_valid",
            "CustomSql",
            "latitude BETWEEN -90 AND 90 AND longitude BETWEEN -180 AND 180",
            "Error",
            required_columns=("latitude", "longitude"),
            description="NASA POWER coordinates must fall within valid WGS84 bounds.",
        ),
        DataQualityRule(
            "nasa_no_unsanitized_sentinels",
            "CustomSql",
            "(allsky_sfc_sw_dwn_w_m2 IS NULL OR (allsky_sfc_sw_dwn_w_m2 >= 0 AND allsky_sfc_sw_dwn_w_m2 <= 1500)) AND (air_temp_c IS NULL OR (air_temp_c BETWEEN -60.0 AND 65.0))",
            "Error",
            required_columns=("allsky_sfc_sw_dwn_w_m2", "air_temp_c"),
            description="Silver NASA POWER must nullify -999/-99 sentinels and enforce physical bounds.",
        ),
        DataQualityRule(
            "nasa_pressure_hpa_bounds",
            "CustomSql",
            "surface_pressure_hpa IS NULL OR (surface_pressure_hpa > 300.0 AND surface_pressure_hpa <= 1150.0)",
            "Warning",
            required_columns=("surface_pressure_hpa",),
            description="NASA POWER surface pressure must be converted from kPa to hPa (300-1150 hPa).",
        ),
    ],
    "eia": [
        DataQualityRule(
            "eia_period_valid",
            "CustomSql",
            "period IS NOT NULL AND LENGTH(period) >= 7 AND year BETWEEN 2000 AND 2100 AND month BETWEEN 1 AND 12",
            "Error",
            required_columns=("period", "year", "month"),
            description="EIA Form 923 Silver records must have valid period, year, and month (monthly grain).",
        ),
        DataQualityRule(
            "eia_state_code_valid",
            "Completeness",
            "state_code IS NOT NULL AND LENGTH(TRIM(state_code)) > 0",
            "Error",
            required_columns=("state_code",),
            description="EIA Form 923 requires non-empty state_code.",
        ),
        DataQualityRule(
            "source_system_valid",
            "CustomSql",
            "source_system IN ('eia', 'eia_861m')",
            "Error",
            required_columns=("source_system",),
            description="EIA lineage tag validation.",
        ),
        DataQualityRule(
            "eia_generation_consistent",
            "CustomSql",
            "generation_mwh IS NULL OR generation_thousand_mwh IS NULL OR ABS(generation_mwh - (generation_thousand_mwh * 1000.0)) < 1e-3",
            "Error",
            required_columns=("generation_mwh", "generation_thousand_mwh"),
            description="Derived MWh must match thousand-MWh * 1000.",
        ),
    ],
    "eia_retail": [
        DataQualityRule(
            "eia_retail_period_valid",
            "CustomSql",
            "period IS NOT NULL AND LENGTH(period) >= 7 AND year BETWEEN 2000 AND 2100 AND month BETWEEN 1 AND 12",
            "Error",
            required_columns=("period", "year", "month"),
            description="EIA 861M Silver records require valid monthly grain period/year/month.",
        ),
        DataQualityRule(
            "eia_retail_state_code_valid",
            "Completeness",
            "state_code IS NOT NULL AND LENGTH(TRIM(state_code)) > 0",
            "Error",
            required_columns=("state_code",),
            description="EIA 861M requires non-empty state_code.",
        ),
        DataQualityRule(
            "eia_retail_price_non_negative",
            "CustomSql",
            "price_cents_per_kwh IS NULL OR price_cents_per_kwh >= 0",
            "Error",
            required_columns=("price_cents_per_kwh",),
            description="Retail price cents/kWh cannot be negative.",
        ),
        DataQualityRule(
            "source_system_valid",
            "CustomSql",
            "source_system IN ('eia', 'eia_861m')",
            "Error",
            required_columns=("source_system",),
            description="EIA 861M source_system tag validation.",
        ),
    ],
}


def filter_applicable_rules(
    rules: List[DataQualityRule],
    available_columns: Optional[Iterable[str]],
) -> List[DataQualityRule]:
    """Filter DQ rules to those whose required columns exist in the target schema."""
    if available_columns is None:
        return list(rules)
    col_set = {str(c).lower() for c in available_columns}
    return [
        r for r in rules
        if not r.required_columns or all(req.lower() in col_set for req in r.required_columns)
    ]


def get_dq_rules(
    source: str,
    layer: str,
    table_name: Optional[str] = None,
    available_columns: Optional[Iterable[str]] = None,
) -> List[DataQualityRule]:
    """Get applicable Data Quality Rules for a given source, layer, optional table_name, and schema."""
    layer_norm = (layer or "").strip().lower()
    src_norm = _normalize_dq_source(source, table_name=table_name)

    if layer_norm == "bronze":
        rules = list(_BRONZE_RULES.get(src_norm, []))
    elif layer_norm == "silver":
        rules = list(_SILVER_RULES.get(src_norm, []))
    else:
        rules = []

    return filter_applicable_rules(rules, available_columns)


def get_applicable_dq_rules(
    source: str,
    layer: str,
    table_name: Optional[str] = None,
    available_columns: Optional[Iterable[str]] = None,
) -> List[DataQualityRule]:
    """Explicit alias returning schema-applicable rules for a source dataset and layer."""
    return get_dq_rules(source=source, layer=layer, table_name=table_name, available_columns=available_columns)


def build_single_pass_rule_specs(rules: List[DataQualityRule]) -> List[Dict[str, Any]]:
    """Build deterministic pass/fail aggregation column aliases for a rule list."""
    return [
        {
            "index": idx,
            "rule": rule,
            "pass_alias": f"__pass_{idx}",
            "fail_alias": f"__fail_{idx}",
        }
        for idx, rule in enumerate(rules)
    ]


def summarize_single_pass_agg_result(
    agg_row: Dict[str, Any],
    rules: List[DataQualityRule],
    run_id: str = "",
    run_date: str = "",
    source: str = "",
    layer: str = "",
    table_name: str = "",
) -> Tuple[int, List[Dict[str, Any]], int, List[DataQualityRule]]:
    """Convert single-pass aggregation metrics into audit records and failing Error rule list."""
    total_records = int(agg_row.get("__total_records") or 0)
    rule_results: List[Dict[str, Any]] = []
    failing_error_rules: List[DataQualityRule] = []
    total_critical_violations = 0

    for idx, rule in enumerate(rules):
        pass_count = int(agg_row.get(f"__pass_{idx}") or 0)
        fail_count = int(agg_row.get(f"__fail_{idx}") or 0)
        pass_rate = round(pass_count / total_records, 6) if total_records > 0 else 1.0
        rule_results.append({
            "run_id": run_id,
            "run_date": run_date,
            "source": source,
            "layer": layer,
            "table_name": table_name,
            "rule_name": rule.name,
            "rule_type": rule.rule_type,
            "severity": rule.severity,
            "pass_count": pass_count,
            "fail_count": fail_count,
            "pass_rate": pass_rate,
        })
        if rule.severity == "Error" and fail_count > 0:
            failing_error_rules.append(rule)
            total_critical_violations += fail_count

    return total_records, rule_results, total_critical_violations, failing_error_rules


def evaluate_records_single_pass(
    records: List[Dict[str, Any]],
    source: str,
    layer: str,
    table_name: Optional[str] = None,
    run_id: str = "local-eval",
    run_date: str = "",
) -> Dict[str, Any]:
    """Evaluate applicable DQ rules on in-memory records using a single-pass SQLite aggregation.

    Tracks Spark scan equivalence (`agg_passes = 1`) and returns pass/fail summary +
    critical quarantined rows without evaluating rules one scan at a time.
    """
    import sqlite3

    available_columns = list(records[0].keys()) if records else None
    rules = get_dq_rules(
        source=source,
        layer=layer,
        table_name=table_name,
        available_columns=available_columns,
    )
    if not rules:
        return {
            "total_records": len(records),
            "rules_evaluated": [],
            "rule_results": [],
            "failing_error_rules": [],
            "quarantined_rows": [],
            "quarantined_count": 0,
            "agg_passes": 0,
            "passed": True,
        }

    cols = sorted({c for r in records for c in r.keys()} | {rc for rule in rules for rc in rule.required_columns})
    if not cols:
        cols = ["_dummy"]

    def _quote_ident(name: str) -> str:
        safe = str(name).replace('"', '""')
        return f'"{safe}"'

    conn = sqlite3.connect(":memory:")
    try:
        col_defs = ", ".join(f"{_quote_ident(c)}" for c in cols)
        conn.execute(f"CREATE TABLE target_table ({col_defs})")
        if records:
            placeholders = ", ".join("?" for _ in cols)
            insert_cols = ", ".join(_quote_ident(c) for c in cols)
            conn.executemany(
                f"INSERT INTO target_table ({insert_cols}) VALUES ({placeholders})",
                [[r.get(c) for c in cols] for r in records],
            )

        agg_selects = ["COUNT(*) AS __total_records"]
        for idx, rule in enumerate(rules):
            # Coalesce handles SQL NULL three-valued logic consistently with Spark CASE WHEN ... ELSE FALSE END
            cond_sql = f"COALESCE(({rule.expression}), 0)"
            agg_selects.append(f"COALESCE(SUM(CASE WHEN {cond_sql} THEN 1 ELSE 0 END), 0) AS __pass_{idx}")
            agg_selects.append(f"COALESCE(SUM(CASE WHEN NOT {cond_sql} THEN 1 ELSE 0 END), 0) AS __fail_{idx}")

        cur = conn.execute(f"SELECT {', '.join(agg_selects)} FROM target_table")
        row_tuple = cur.fetchone()
        headers = [d[0] for d in cur.description]
        agg_row = dict(zip(headers, row_tuple))
        agg_passes = 1

        total_records, rule_results, _violations, failing_error_rules = summarize_single_pass_agg_result(
            agg_row=agg_row,
            rules=rules,
            run_id=run_id,
            run_date=run_date,
            source=source,
            layer=layer,
            table_name=table_name or "",
        )

        quarantined_rows: List[Dict[str, Any]] = []
        if failing_error_rules and records:
            err_checks = [
                f"CASE WHEN NOT COALESCE(({r.expression}), 0) THEN '{str(r.name).replace(chr(39), chr(39) * 2)}' ELSE NULL END"
                for r in failing_error_rules
            ]
            any_err_pred = " OR ".join(f"(NOT COALESCE(({r.expression}), 0))" for r in failing_error_rules)
            # Evaluate each failing rule tag in one pass to preserve row-level multi-rule reasons
            q_cur = conn.execute(
                f"SELECT rowid AS __rowid__, {', '.join(err_checks)} FROM target_table WHERE {any_err_pred}"
            )
            for q_tuple in q_cur.fetchall():
                idx_0 = int(q_tuple[0]) - 1
                reasons = [val for val in q_tuple[1:] if val is not None]
                row_copy = dict(records[idx_0])
                row_copy["quarantine_reason"] = "; ".join(reasons)
                quarantined_rows.append(row_copy)

        return {
            "total_records": total_records,
            "rules_evaluated": [r.name for r in rules],
            "rule_results": rule_results,
            "failing_error_rules": [r.name for r in failing_error_rules],
            "quarantined_rows": quarantined_rows,
            "quarantined_count": len(quarantined_rows),
            "agg_passes": agg_passes,
            "passed": len(failing_error_rules) == 0,
        }
    finally:
        conn.close()
