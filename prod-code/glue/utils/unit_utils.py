"""Unit conversion utilities for Solar telemetry data.

Provides a comprehensive registry of physical unit conversions to enforce
canonical units across the data platform (e.g., all power to kW, energy to kWh).
"""
import logging
import re
from typing import Dict, Any, Callable, Optional, Tuple

try:
    from pyspark.sql import DataFrame
    from pyspark.sql import functions as F
    from pyspark.sql.types import DoubleType
    HAS_PYSPARK = True
except ImportError:
    DataFrame = Any
    F = None
    DoubleType = None
    HAS_PYSPARK = False

logger = logging.getLogger(__name__)

class UnknownUnitError(Exception):
    """Raised when an unrecognized unit is encountered."""
    pass

class UnitConverter:
    """Registry and engine for unit conversions."""

    # Canonical units mapping
    CANONICAL_UNITS = {
        'power': 'kw',
        'energy': 'kwh',
        'temperature': 'c',
        'pressure': 'hpa',
        'speed': 'm/s',
        'irradiance': 'w/m2'
    }

    # Conversion multipliers to base/canonical unit
    _MULTIPLIERS = {
        'power': {
            'w': 0.001,
            'kw': 1.0,
            'mw': 1000.0
        },
        'energy': {
            'wh': 0.001,
            'kwh': 1.0,
            'mwh': 1000.0
        },
        'pressure': {
            'mbar': 1.0,  # 1 mbar = 1 hPa
            'hpa': 1.0,
            'kpa': 10.0,
            'pa': 0.01
        },
        'speed': {
            'm/s': 1.0,
            'mph': 0.44704,
            'km/h': 0.277778
        },
        'irradiance': {
            'w/m2': 1.0,
            'w/m^2': 1.0,
            'kw/m2': 1000.0
        }
    }

    @classmethod
    def get_multiplier(cls, category: str, from_unit: str) -> float:
        """Get the multiplication factor to convert from_unit to canonical."""
        from_unit = from_unit.lower().strip()
        if category not in cls._MULTIPLIERS:
            raise UnknownUnitError(f"Unknown category: {category}")
            
        if from_unit not in cls._MULTIPLIERS[category]:
            raise UnknownUnitError(f"Unknown unit '{from_unit}' for category '{category}'")
            
        return cls._MULTIPLIERS[category][from_unit]

    @classmethod
    def convert_value(cls, category: str, value: Optional[float], from_unit: str) -> Optional[float]:
        """Convert a scalar value to canonical unit."""
        if value is None:
            return None
        from_unit = from_unit.lower().strip()
        if category == 'temperature':
            if from_unit == 'c':
                return float(value)
            elif from_unit == 'f':
                return float((value - 32.0) * (5.0 / 9.0))
            elif from_unit == 'k':
                return float(value - 273.15)
            else:
                raise UnknownUnitError(f"Unknown temperature unit: {from_unit}")
        multiplier = cls.get_multiplier(category, from_unit)
        return float(value * multiplier)

    def convert(self, value: Optional[float], from_unit: str, to_unit: Optional[str] = None) -> Optional[float]:
        """Convert a scalar value from source unit to target unit (defaults to canonical)."""
        if value is None:
            return None
        from_u = from_unit.lower().strip()
        category = None
        if from_u in ['w', 'kw', 'mw']:
            category = 'power'
        elif from_u in ['wh', 'kwh', 'mwh']:
            category = 'energy'
        elif from_u in ['c', 'f', 'k']:
            category = 'temperature'
        elif from_u in ['mbar', 'hpa', 'kpa', 'pa']:
            category = 'pressure'
        elif from_u in ['m/s', 'mph', 'km/h']:
            category = 'speed'
        elif from_u in ['w/m2', 'w/m^2', 'kw/m2']:
            category = 'irradiance'
        else:
            raise UnknownUnitError(f"Unknown unit: {from_unit}")

        canonical_val = self.convert_value(category, value, from_u)
        if to_unit is None or to_unit.lower() == self.CANONICAL_UNITS.get(category):
            return canonical_val
        target_mult = self.get_multiplier(category, to_unit.lower().strip())
        return float(canonical_val / target_mult)

    @classmethod
    def auto_detect_unit(cls, column_name: str) -> Tuple[Optional[str], Optional[str]]:
        """
        Attempt to detect category and unit from column name suffixes.
        e.g., 'active_power_kw' -> ('power', 'kw')
        """
        col_lower = column_name.lower()
        
        # Check power
        if re.search(r'_(w|kw|mw)$', col_lower):
            unit = col_lower.split('_')[-1]
            return 'power', unit
            
        # Check energy
        if re.search(r'_(wh|kwh|mwh)$', col_lower):
            unit = col_lower.split('_')[-1]
            return 'energy', unit
            
        # Check temp
        if re.search(r'_temp(?:erature)?_(c|f)$', col_lower):
            unit = col_lower.split('_')[-1]
            return 'temperature', unit
            
        return None, None

def convert_power_to_kw(col_name: str, from_unit: str):
    """PySpark Column function to convert power to kW."""
    if not HAS_PYSPARK:
        raise RuntimeError("PySpark is required to generate Column expressions.")
    multiplier = UnitConverter.get_multiplier('power', from_unit)
    return (F.col(col_name).cast(DoubleType()) * F.lit(multiplier)).alias(col_name)

def convert_energy_to_kwh(col_name: str, from_unit: str):
    """PySpark Column function to convert energy to kWh."""
    if not HAS_PYSPARK:
        raise RuntimeError("PySpark is required to generate Column expressions.")
    multiplier = UnitConverter.get_multiplier('energy', from_unit)
    return (F.col(col_name).cast(DoubleType()) * F.lit(multiplier)).alias(col_name)

def convert_temp_to_celsius(col_name: str, from_unit: str):
    """PySpark Column function to convert temperature to Celsius."""
    if not HAS_PYSPARK:
        raise RuntimeError("PySpark is required to generate Column expressions.")
    from_unit = from_unit.lower().strip()
    col = F.col(col_name).cast(DoubleType())
    
    if from_unit == 'c':
        return col.alias(col_name)
    elif from_unit == 'f':
        return ((col - F.lit(32.0)) * F.lit(5.0 / 9.0)).alias(col_name)
    elif from_unit == 'k':
        return (col - F.lit(273.15)).alias(col_name)
    else:
        raise UnknownUnitError(f"Unknown temperature unit: {from_unit}")

def convert_pressure_to_hpa(col_name: str, from_unit: str):
    """PySpark Column function to convert pressure to hPa."""
    if not HAS_PYSPARK:
        raise RuntimeError("PySpark is required to generate Column expressions.")
    multiplier = UnitConverter.get_multiplier('pressure', from_unit)
    return (F.col(col_name).cast(DoubleType()) * F.lit(multiplier)).alias(col_name)

def convert_speed_to_ms(col_name: str, from_unit: str):
    """PySpark Column function to convert speed to m/s."""
    if not HAS_PYSPARK:
        raise RuntimeError("PySpark is required to generate Column expressions.")
    multiplier = UnitConverter.get_multiplier('speed', from_unit)
    return (F.col(col_name).cast(DoubleType()) * F.lit(multiplier)).alias(col_name)

def standardize_dataframe_units(df: DataFrame) -> DataFrame:
    """
    Auto-detect units from column names and standardize them to canonical units.
    Note: This renames the columns to strip the original unit and append the canonical one.
    """
    if not HAS_PYSPARK:
        raise RuntimeError("PySpark is required for DataFrame unit standardization.")
    logger.info("Auto-standardizing units across DataFrame")
    select_exprs = []
    
    for col_name in df.columns:
        category, unit = UnitConverter.auto_detect_unit(col_name)
        if category and unit:
            base_name = col_name.rsplit('_', 1)[0]
            canonical_unit = UnitConverter.CANONICAL_UNITS[category]
            new_col_name = f"{base_name}_{canonical_unit}"
            
            if category == 'power' and unit != canonical_unit:
                select_exprs.append(convert_power_to_kw(col_name, unit).alias(new_col_name))
            elif category == 'energy' and unit != canonical_unit:
                select_exprs.append(convert_energy_to_kwh(col_name, unit).alias(new_col_name))
            elif category == 'temperature' and unit != canonical_unit:
                select_exprs.append(convert_temp_to_celsius(col_name, unit).alias(new_col_name))
            else:
                select_exprs.append(F.col(col_name).alias(new_col_name))
        else:
            select_exprs.append(F.col(col_name))
            
    return df.select(*select_exprs)
