"""OpenEDI PVDAQ EAV measurement calibration, metadata joining, and standardization utilities.

Preserves source fidelity from bronze EAV model and produces canonical silver measurements
and derived wide analytical representations without destructive pivots.
"""
import logging
from typing import Dict, Any, List, Optional, Tuple

logger = logging.getLogger(__name__)

# Standard documented OEDI PVDAQ default metric definitions
CANONICAL_METRIC_DEFINITIONS: Dict[str, Dict[str, Any]] = {
    "ac_power": {"common_name": "ac_power_kw", "units": "W", "calc_scale": 1.0, "calc_offset": 0.0, "canonical_unit": "kW"},
    "dc_power": {"common_name": "dc_power_kw", "units": "W", "calc_scale": 1.0, "calc_offset": 0.0, "canonical_unit": "kW"},
    "energy": {"common_name": "energy_kwh", "units": "Wh", "calc_scale": 1.0, "calc_offset": 0.0, "canonical_unit": "kWh"},
    "poa_irradiance": {"common_name": "poa_irradiance_w_m2", "units": "W/m^2", "calc_scale": 1.0, "calc_offset": 0.0, "canonical_unit": "W/m^2"},
    "ambient_temp": {"common_name": "ambient_temp_c", "units": "C", "calc_scale": 1.0, "calc_offset": 0.0, "canonical_unit": "°C"},
    "module_temp": {"common_name": "module_temp_c", "units": "C", "calc_scale": 1.0, "calc_offset": 0.0, "canonical_unit": "°C"},
}


def calibrate_and_standardize_metric(
    metric_id: str,
    raw_value: Optional[float],
    metadata_registry: Optional[Dict[str, Dict[str, Any]]] = None
) -> Dict[str, Any]:
    """
    Apply documented source calibration (calc_scale, calc_offset) and canonical unit conversion.

    Returns:
        Dict containing:
        - metric_id: str
        - canonical_name: str
        - raw_value: Optional[float]
        - calibrated_value: Optional[float]
        - canonical_value: Optional[float]
        - canonical_unit: str
        - quality_flags: List[str]
    """
    registry = metadata_registry or CANONICAL_METRIC_DEFINITIONS
    meta = registry.get(str(metric_id).lower().strip())

    quality_flags = []
    if raw_value is None:
        quality_flags.append("NULL_RAW_VALUE")
        return {
            "metric_id": metric_id,
            "canonical_name": meta.get("common_name", f"unknown_{metric_id}") if meta else f"unknown_{metric_id}",
            "raw_value": None,
            "calibrated_value": None,
            "canonical_value": None,
            "canonical_unit": meta.get("canonical_unit", "UNKNOWN") if meta else "UNKNOWN",
            "quality_flags": quality_flags
        }

    if not meta:
        quality_flags.append("UNKNOWN_METRIC_ID")
        return {
            "metric_id": metric_id,
            "canonical_name": f"unknown_{metric_id}",
            "raw_value": float(raw_value),
            "calibrated_value": float(raw_value),
            "canonical_value": float(raw_value),
            "canonical_unit": "UNKNOWN",
            "quality_flags": quality_flags
        }

    # 1. Apply documented source calibration: (raw * scale) + offset
    scale = float(meta.get("calc_scale", 1.0) or 1.0)
    offset = float(meta.get("calc_offset", 0.0) or 0.0)
    calibrated = (float(raw_value) * scale) + offset
    if scale != 1.0 or offset != 0.0:
        quality_flags.append("CALIBRATION_SCALED")

    # 2. Canonical unit conversion
    unit = str(meta.get("units", "")).strip().lower()
    canonical_val = calibrated
    canonical_unit = meta.get("canonical_unit", "UNKNOWN")

    if not unit:
        quality_flags.append("MISSING_UNIT_METADATA")
    elif unit in ("w", "watt", "watts"):
        canonical_val = calibrated / 1000.0
        canonical_unit = "kW"
    elif unit in ("kw", "kilowatt"):
        canonical_val = calibrated
        canonical_unit = "kW"
    elif unit in ("wh", "watthour", "watthours"):
        canonical_val = calibrated / 1000.0
        canonical_unit = "kWh"
    elif unit in ("kwh", "kilowatthour"):
        canonical_val = calibrated
        canonical_unit = "kWh"
    elif unit in ("c", "degc", "celsius"):
        canonical_val = calibrated
        canonical_unit = "°C"
    elif unit in ("w/m^2", "w/m2", "wm2"):
        canonical_val = calibrated
        canonical_unit = "W/m^2"

    return {
        "metric_id": metric_id,
        "canonical_name": meta.get("common_name", metric_id),
        "raw_value": float(raw_value),
        "calibrated_value": float(calibrated),
        "canonical_value": float(canonical_val),
        "canonical_unit": canonical_unit,
        "quality_flags": quality_flags
    }


def pivot_eav_to_wide(
    eav_records: List[Dict[str, Any]],
    metadata_registry: Optional[Dict[str, Dict[str, Any]]] = None
) -> List[Dict[str, Any]]:
    """
    Deterministically pivot standardized EAV records into wide analytical rows per (system_id, timestamp).
    Handles systems with different metric availability, multiple metrics per timestamp,
    unknown metrics, and missing optional metrics without data loss.
    """
    grouped: Dict[Tuple[str, str], Dict[str, Any]] = {}

    for r in eav_records:
        sys_id = str(r.get("system_id", "UNKNOWN"))
        ts = str(r.get("measured_on", r.get("event_timestamp_utc", "")))
        key = (sys_id, ts)

        if key not in grouped:
            grouped[key] = {
                "system_id": sys_id,
                "measured_on": ts,
                "ac_power_kw": None,
                "dc_power_kw": None,
                "energy_kwh": None,
                "poa_irradiance_w_m2": None,
                "ambient_temp_c": None,
                "module_temp_c": None,
                "unknown_metrics": {},
                "quality_flags": set()
            }

        res = calibrate_and_standardize_metric(
            metric_id=r.get("metric_id", ""),
            raw_value=r.get("raw_value", r.get("value")),
            metadata_registry=metadata_registry
        )

        for qf in res["quality_flags"]:
            grouped[key]["quality_flags"].add(qf)

        cname = res["canonical_name"]
        val = res["canonical_value"]

        if cname == "ac_power_kw":
            grouped[key]["ac_power_kw"] = val
        elif cname == "dc_power_kw":
            grouped[key]["dc_power_kw"] = val
        elif cname == "energy_kwh":
            grouped[key]["energy_kwh"] = val
        elif cname == "poa_irradiance_w_m2":
            grouped[key]["poa_irradiance_w_m2"] = val
        elif cname == "ambient_temp_c":
            grouped[key]["ambient_temp_c"] = val
        elif cname == "module_temp_c":
            grouped[key]["module_temp_c"] = val
        else:
            grouped[key]["unknown_metrics"][cname] = val

    # Format output rows
    wide_rows = []
    for (sys_id, ts), row in sorted(grouped.items()):
        row_copy = dict(row)
        row_copy["quality_flags"] = sorted(list(row["quality_flags"]))
        wide_rows.append(row_copy)

    return wide_rows
