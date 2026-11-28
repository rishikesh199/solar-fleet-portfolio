"""Unit tests for unit conversion utilities."""
import pytest
from glue.utils.unit_utils import (
    UnitConverter, 
    UnknownUnitError
)

def test_watts_to_kilowatts():
    multiplier = UnitConverter.get_multiplier('power', 'w')
    assert multiplier == 0.001
    val = UnitConverter.convert_value('power', 50000.0, 'w')
    assert val == 50.0

def test_megawatts_to_kilowatts():
    multiplier = UnitConverter.get_multiplier('power', 'mw')
    assert multiplier == 1000.0
    val = UnitConverter.convert_value('power', 2.5, 'mw')
    assert val == 2500.0

def test_wh_to_kwh():
    multiplier = UnitConverter.get_multiplier('energy', 'wh')
    assert multiplier == 0.001
    val = UnitConverter.convert_value('energy', 125000.0, 'wh')
    assert val == 125.0

def test_mwh_to_kwh():
    multiplier = UnitConverter.get_multiplier('energy', 'mwh')
    assert multiplier == 1000.0
    val = UnitConverter.convert_value('energy', 3.2, 'mwh')
    assert val == 3200.0

def test_fahrenheit_to_celsius():
    val = UnitConverter.convert_value('temperature', 77.0, 'f')
    assert pytest.approx(val, 0.01) == 25.0
    # Freezing point
    assert pytest.approx(UnitConverter.convert_value('temperature', 32.0, 'f'), 0.01) == 0.0

def test_celsius_unchanged():
    val = UnitConverter.convert_value('temperature', 25.0, 'c')
    assert val == 25.0

def test_kelvin_to_celsius():
    val = UnitConverter.convert_value('temperature', 298.15, 'k')
    assert pytest.approx(val, 0.01) == 25.0

def test_mbar_to_hpa():
    multiplier = UnitConverter.get_multiplier('pressure', 'mbar')
    assert multiplier == 1.0
    val = UnitConverter.convert_value('pressure', 1013.25, 'mbar')
    assert val == 1013.25

def test_kpa_to_hpa():
    multiplier = UnitConverter.get_multiplier('pressure', 'kpa')
    assert multiplier == 10.0
    val = UnitConverter.convert_value('pressure', 101.325, 'kpa')
    assert pytest.approx(val, 0.001) == 1013.25

def test_mph_to_ms():
    multiplier = UnitConverter.get_multiplier('speed', 'mph')
    assert pytest.approx(multiplier, 0.0001) == 0.44704
    val = UnitConverter.convert_value('speed', 10.0, 'mph')
    assert pytest.approx(val, 0.001) == 4.4704

def test_unknown_unit_raises():
    with pytest.raises(UnknownUnitError):
        UnitConverter.get_multiplier('power', 'horsepower')

def test_auto_detect_unit():
    cat, unit = UnitConverter.auto_detect_unit('ac_power_w')
    assert cat == 'power'
    assert unit == 'w'

    cat, unit = UnitConverter.auto_detect_unit('daily_energy_mwh')
    assert cat == 'energy'
    assert unit == 'mwh'

    cat, unit = UnitConverter.auto_detect_unit('ambient_temp_f')
    assert cat == 'temperature'
    assert unit == 'f'
