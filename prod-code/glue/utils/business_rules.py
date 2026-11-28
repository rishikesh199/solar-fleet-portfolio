"""Solar business logic formulas and classification rules.

Implements core domain formulas for:
- Performance Ratio (PR)
- Capacity Factor / CUF
- Specific Yield
- Expected Generation
- Energy Loss calculation and clamping
- Suspected Loss Reason classification
- Inverter Efficiency
- Peak Sun Hours
"""
import logging
from typing import Optional, Tuple

logger = logging.getLogger(__name__)

DEFAULT_SYSTEM_DERATE_FACTOR = 0.85
G_STC_KW_M2 = 1.0  # Standard Test Conditions Irradiance (1000 W/m2 = 1.0 kW/m2)

def calculate_performance_ratio(
    actual_energy_kwh: float,
    poa_irradiance_kwh_m2: float,
    nameplate_capacity_kw: float
) -> Optional[float]:
    """
    Calculate Performance Ratio (PR) according to IEC 61724.
    PR = Actual Energy (kWh) / ((POA Irradiance (kWh/m2) / G_STC (1.0 kW/m2)) * Nameplate Capacity (kW))
    Note: PR is NOT clamped to [0, 1] to preserve real physical overperformance or sensor calibration discrepancies.
    """
    if nameplate_capacity_kw <= 0 or poa_irradiance_kwh_m2 <= 0:
        return None
    reference_energy = (poa_irradiance_kwh_m2 / G_STC_KW_M2) * nameplate_capacity_kw
    if reference_energy <= 0:
        return None
    return float(actual_energy_kwh / reference_energy)

def calculate_capacity_factor(
    actual_energy_kwh: float,
    nameplate_capacity_kw: float,
    hours: float = 24.0
) -> Optional[float]:
    """Calculate Capacity Factor (CUF)."""
    if nameplate_capacity_kw <= 0 or hours <= 0:
        return None
    max_possible_energy = nameplate_capacity_kw * hours
    return float(actual_energy_kwh / max_possible_energy)

def calculate_specific_yield(
    actual_energy_kwh: float,
    nameplate_capacity_kwp: float
) -> Optional[float]:
    """Calculate Specific Yield (kWh/kWp)."""
    if nameplate_capacity_kwp <= 0:
        return None
    return float(actual_energy_kwh / nameplate_capacity_kwp)

def calculate_expected_generation(
    poa_irradiance_kwh_m2: Optional[float],
    nameplate_capacity_kwp: Optional[float],
    derate_factor: float = DEFAULT_SYSTEM_DERATE_FACTOR,
    g_stc: float = G_STC_KW_M2
) -> Optional[float]:
    """
    Calculate modeled expected generation (kWh) according to IEC 61724.
    E_expected = (H_POA * P_STC / G_STC) * eta_derate
    where:
      H_POA = Plane of Array insolation (kWh/m2)
      P_STC = Nameplate DC capacity at Standard Test Conditions (kWp)
      G_STC = Reference STC irradiance (1.0 kW/m2)
      eta_derate = System performance derate factor (0.85)

    Contractual semantics:
      - Returns None if poa_irradiance_kwh_m2 is None, negative, or invalid.
      - Returns None if nameplate_capacity_kwp is None or non-positive.
      - Returns None if reference irradiance g_stc or derate_factor is non-positive.
      - Returns 0.0 only when poa_irradiance_kwh_m2 is strictly 0.0 with valid system capacity.
    """
    if poa_irradiance_kwh_m2 is None or nameplate_capacity_kwp is None or g_stc is None or derate_factor is None:
        return None
    if poa_irradiance_kwh_m2 < 0.0 or nameplate_capacity_kwp <= 0.0 or g_stc <= 0.0 or derate_factor <= 0.0:
        return None
    if poa_irradiance_kwh_m2 == 0.0:
        return 0.0
    return float((poa_irradiance_kwh_m2 * nameplate_capacity_kwp / g_stc) * derate_factor)

def calculate_energy_loss(
    expected_energy_kwh: Optional[float],
    actual_energy_kwh: Optional[float]
) -> Tuple[Optional[float], Optional[float]]:
    """
    Calculate energy loss in kWh and percentage.
    Loss is clamped at 0 (if actual > expected, overperformance -> loss = 0).
    Returns (energy_loss_kwh, loss_percentage).

    Contractual semantics:
      - Returns (None, None) if expected_energy_kwh is None or invalid (negative).
      - Returns (0.0, 0.0) if expected_energy_kwh is 0.0 (night / no expected generation).
    """
    if expected_energy_kwh is None or actual_energy_kwh is None or expected_energy_kwh < 0.0 or actual_energy_kwh < 0.0:
        return None, None
    if expected_energy_kwh == 0.0:
        return 0.0, 0.0
    loss_kwh = max(expected_energy_kwh - actual_energy_kwh, 0.0)
    loss_pct = (loss_kwh / expected_energy_kwh) * 100.0
    return loss_kwh, loss_pct

def classify_suspected_loss_reason(
    avg_irradiance_wm2: Optional[float],
    performance_ratio: Optional[float],
    fleet_avg_pr: float = 0.78,
    data_completeness_pct: float = 100.0,
    max_daylight_gap_hours: float = 0.0
) -> str:
    """
    Categorize suspected root cause of generation loss.
    All categories prefixed with 'Suspected:' to avoid false certainty.
    """
    if avg_irradiance_wm2 is None or avg_irradiance_wm2 <= 0.0:
        return "Suspected: INSUFFICIENT_WEATHER_DATA"
    if max_daylight_gap_hours > 2.0:
        return "Suspected: DATA_GAP"
    if data_completeness_pct < 80.0:
        return "Suspected: AVAILABILITY_GAP"
    if avg_irradiance_wm2 < 200.0:
        return "Suspected: LOW_IRRADIANCE"
    if performance_ratio is not None and performance_ratio < (0.5 * fleet_avg_pr):
        return "Suspected: EQUIPMENT_UNDERPERFORMANCE"
    return "Suspected: UNKNOWN"

def calculate_inverter_efficiency(
    ac_power_kw: float,
    dc_power_kw: float
) -> Optional[float]:
    """Calculate inverter conversion efficiency (AC / DC). Returns None if DC <= 0."""
    if dc_power_kw <= 0:
        return None
    efficiency = ac_power_kw / dc_power_kw
    # Physical plausibility clamp
    if efficiency < 0 or efficiency > 1.05:
        return None
    return float(efficiency)

def calculate_peak_sun_hours(daily_cumulative_irradiance_wh_m2: float) -> float:
    """Calculate Peak Sun Hours (PSH = Wh/m2 / 1000 W/m2)."""
    if daily_cumulative_irradiance_wh_m2 <= 0:
        return 0.0
    return float(daily_cumulative_irradiance_wh_m2 / 1000.0)


def calculate_energy_from_power(power_kw: float, delta_hours: float) -> float:
    """Calculate interval energy (kWh) from constant or average power over delta hours."""
    if power_kw <= 0 or delta_hours <= 0:
        return 0.0
    return float(power_kw * delta_hours)


def derive_interval_energy(
    current_meter: Optional[float],
    prev_meter: Optional[float],
    power_kw: Optional[float],
    delta_hours: float
) -> Tuple[float, str, str]:
    """
    Derive defensible interval energy (kWh) handling irregular sampling and meter resets.

    Returns:
        Tuple of (energy_kwh, derivation_method, data_quality_flag)
        derivation_method: 'METER_DELTA', 'POWER_INTEGRATION', 'REPORTED', 'ZERO'
        data_quality_flag: 'VALID', 'METER_RESET', 'EXCESSIVE_GAP', 'IRREGULAR_INTERVAL'
    """
    # 1. Invalid or non-positive time interval
    if delta_hours <= 0:
        return 0.0, "ZERO", "IRREGULAR_INTERVAL"

    # Excessive sampling gap (> 2.0 hours)
    gap_flag = "EXCESSIVE_GAP" if delta_hours > 2.0 else "VALID"

    # 2. Cumulative meter delta logic
    if current_meter is not None and prev_meter is not None:
        if current_meter < prev_meter:
            # Meter reset / rollover detected
            fallback_power = max(power_kw or 0.0, 0.0)
            energy = fallback_power * delta_hours
            return energy, "POWER_INTEGRATION", "METER_RESET"
        else:
            meter_delta = current_meter - prev_meter
            return max(meter_delta, 0.0), "METER_DELTA", gap_flag

    # 3. Fallback to instantaneous power integration
    if power_kw is not None and power_kw > 0:
        integrated = power_kw * delta_hours
        return integrated, "POWER_INTEGRATION", gap_flag

    # 4. Default when both meter and power are null/zero
    return 0.0, "ZERO", gap_flag
