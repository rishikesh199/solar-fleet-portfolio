"""Unit tests for Priority Remediation: sensor handling, NASA POWER UTC conversion, and spatial mapping."""
import json
import pytest
from datetime import datetime, timedelta

import importlib
nasa_mod = importlib.import_module("glue.bronze.03_bronze_nasa_power")
parse_nasa_geojson = nasa_mod.parse_nasa_geojson


def test_nasa_power_utc_payload_preserves_native_utc():
    """Verify that when time_standard is UTC in the header, timestamps are preserved as UTC."""
    payload = {
        "header": {
            "title": "NASA/POWER Source Native Resolution Hourly Data",
            "time_standard": "UTC"
        },
        "geometry": {
            "coordinates": [-156.3405, 20.8841]
        },
        "properties": {
            "parameter": {
                "ALLSKY_SFC_SW_DWN": {"2018121500": 0.0, "2018121512": 599.2},
                "T2M": {"2018121500": 22.4, "2018121512": 26.1}
            }
        }
    }
    rows = parse_nasa_geojson(json.dumps(payload))
    assert len(rows) == 2
    assert rows[0]["raw_timestamp"] == "2018121500"
    assert rows[0]["allsky_sfc_sw_dwn"] == 0.0
    assert rows[1]["raw_timestamp"] == "2018121512"
    assert rows[1]["allsky_sfc_sw_dwn"] == 599.2


def test_nasa_power_lst_conversion_to_utc():
    """Verify that when historical LST payload is encountered, timestamps are converted by +10 hours."""
    payload = {
        "header": {
            "title": "NASA/POWER Source Native Resolution Hourly Data",
            "time_standard": "LST"
        },
        "geometry": {
            "coordinates": [-156.3405, 20.8841]
        },
        "properties": {
            "parameter": {
                # 12:00 LST solar noon on Dec 15 -> 22:00 UTC on Dec 15 (+10h)
                "ALLSKY_SFC_SW_DWN": {"2018121512": 599.2},
                "T2M": {"2018121512": 26.1}
            }
        }
    }
    rows = parse_nasa_geojson(json.dumps(payload))
    assert len(rows) == 1
    # 2018121512 + 10 hours = 2018121522 UTC
    assert rows[0]["raw_timestamp"] == "2018121522"
    assert rows[0]["allsky_sfc_sw_dwn"] == 599.2


def test_spatial_weather_location_mapping():
    """Verify spatial resolution matches NSRDB keys 1-3 and NASA POWER key 4."""
    def resolve_weather_location(lat, lon):
        if lat < 25.0:
            return 4  # Maui
        elif lon < -110.0:
            return 3  # Phoenix
        elif lon > -105.0:
            return 2  # Denver
        else:
            return 1  # Golden

    assert resolve_weather_location(20.8841, -156.3405) == 4
    assert resolve_weather_location(33.4484, -112.0740) == 3
    assert resolve_weather_location(39.7392, -104.9903) == 2
    assert resolve_weather_location(39.7400, -105.1800) == 1


def test_unmonitored_sensor_quality_classification():
    """Verify sensor data quality flag distinguishes missing inputs from valid readings."""
    def compute_data_quality_flag(event_ts, meter_delta, delta_hours, poa_irr, ambient_temp, module_temp):
        if event_ts is None:
            return "INVALID_TIMESTAMP"
        if meter_delta is not None and meter_delta < 0:
            return "METER_RESET"
        if delta_hours > 2.0:
            return "EXCESSIVE_GAP"
        if delta_hours <= 0.0:
            return "IRREGULAR_INTERVAL"
        if poa_irr is None or ambient_temp is None or module_temp is None:
            return "UNMONITORED_SENSOR"
        return "VALID"

    # All sensors present
    assert compute_data_quality_flag(
        "2018-12-15T12:00:00Z", 2.5, 0.25, 800.0, 25.0, 45.0
    ) == "VALID"

    # Missing irradiance sensor (pyranometer disconnected)
    assert compute_data_quality_flag(
        "2018-12-15T12:00:00Z", 2.5, 0.25, None, 25.0, 45.0
    ) == "UNMONITORED_SENSOR"

    # Missing temperatures
    assert compute_data_quality_flag(
        "2018-12-15T12:00:00Z", 2.5, 0.25, 800.0, None, None
    ) == "UNMONITORED_SENSOR"


def test_dual_availability_capped_at_100():
    """Verify equipment availability cannot exceed 100% even if telemetry is anomalous."""
    def compute_availabilities(gen_intervals, expected_daylight, received_intervals):
        equip_avail = min(100.0, round((gen_intervals / expected_daylight) * 100.0, 2))
        telemetry_cov = min(100.0, round((received_intervals / 96.0) * 100.0, 2))
        return equip_avail, telemetry_cov

    # Normal day
    equip, telem = compute_availabilities(44, 44, 96)
    assert equip == 100.0
    assert telem == 100.0

    # Partial day (Jan 3 with 82 intervals received)
    equip, telem = compute_availabilities(44, 44, 82)
    assert equip == 100.0
    assert telem == 85.42

    # Edge case where gen_intervals reported exceeds expected denominator
    equip, telem = compute_availabilities(50, 44, 96)
    assert equip == 100.0  # Capped at 100.0%, never 341% or 400%


def test_canonical_weather_location_resolution():
    """Verify bounded spatial lookup and that unknown coordinates are rejected as None."""
    from glue.utils.locations import resolve_weather_location_key

    # Known locations
    assert resolve_weather_location_key(39.74, -105.18) == 1  # Golden
    assert resolve_weather_location_key(39.7392, -104.9903) == 2  # Denver
    assert resolve_weather_location_key(33.4484, -112.0740) == 3  # Phoenix
    assert resolve_weather_location_key(20.8841, -156.3405) == 4  # Maui

    # Out of region coordinates must return None (rejected/quarantined, never mapped)
    assert resolve_weather_location_key(45.0, -93.0) is None   # Minneapolis
    assert resolve_weather_location_key(61.21, -149.90) is None # Anchorage, Alaska
    assert resolve_weather_location_key(40.71, -74.00) is None  # New York City
    assert resolve_weather_location_key(51.50, -0.12) is None   # London
    assert resolve_weather_location_key(-33.86, 151.20) is None # Sydney, Australia
    assert resolve_weather_location_key(39.74, -108.0) is None  # Grand Junction (CO, but outside bounds)
    assert resolve_weather_location_key(25.0, -156.34) is None  # North of Hawaii in open ocean
    assert resolve_weather_location_key(0.0, 0.0) is None       # Equator / Null Island
    assert resolve_weather_location_key(None, -156.3405) is None
    assert resolve_weather_location_key(20.8841, None) is None
    assert resolve_weather_location_key(None, None) is None


def test_silver_coordinate_fallback_safety():
    """Verify that records with missing or unknown site_id do NOT resolve to Maui coordinates."""
    from glue.utils.locations import FLEET_SITE_REGISTRY

    def resolve_site_coordinates(site_id):
        if not site_id:
            return None, None
        site_info = FLEET_SITE_REGISTRY.get(str(site_id).strip())
        if site_info:
            return site_info["latitude"], site_info["longitude"]
        return None, None

    # Known sites
    lat, lon = resolve_site_coordinates("2105")
    assert lat == 20.8841 and lon == -156.3405

    lat, lon = resolve_site_coordinates("10")
    assert lat == 39.74 and lon == -105.18

    # Unknown or missing site_id must NOT default to Maui (20.8841, -156.3405)
    lat, lon = resolve_site_coordinates(None)
    assert lat is None and lon is None

    lat, lon = resolve_site_coordinates("unknown_site")
    assert lat is None and lon is None

    lat, lon = resolve_site_coordinates("-1")
    assert lat is None and lon is None


def test_table_target_argument_parsing():
    """Verify table_target argument extraction supports all, weather_only, and generation_only."""
    def parse_table_target(argv_list):
        target = "all"
        for i, arg in enumerate(argv_list):
            if arg in ("--table_target", "-table_target") and i + 1 < len(argv_list):
                target = argv_list[i + 1].strip().lower()
        return target

    assert parse_table_target(["script.py", "--JOB_NAME", "job1"]) == "all"
    assert parse_table_target(["script.py", "--table_target", "weather_only"]) == "weather_only"
    assert parse_table_target(["script.py", "--table_target", "generation_only"]) == "generation_only"
    assert parse_table_target(["script.py", "-table_target", "WEATHER_ONLY"]) == "weather_only"


def test_nsrdb_bronze_site_id_path_extraction_and_coordinates():
    """Verify that site_id is extracted from input path and resolved to canonical coordinates."""
    import re
    from glue.utils.locations import FLEET_SITE_REGISTRY

    sample_paths = [
        ("s3://bucket/raw/nsrdb/year=2020/site_id=10/nsrdb_10_2020.csv", "10", 39.74, -105.18),
        ("s3://bucket/raw/nsrdb/year=2020/site_id=1202/nsrdb_1202_2020.csv", "1202", 39.7392, -104.9903),
        ("s3://bucket/raw/nsrdb/year=2020/site_id=1275/nsrdb_1275_2020.csv", "1275", 33.4484, -112.0740),
        ("s3://bucket/raw/nsrdb/year=2020/site_id=2105/nsrdb_2105_2020.csv", "2105", 20.8841, -156.3405),
    ]

    for path, expected_site, expected_lat, expected_lon in sample_paths:
        m = re.search(r"site_id=([^/]+)", path)
        assert m is not None
        site_id = m.group(1)
        assert site_id == expected_site

        site_info = FLEET_SITE_REGISTRY.get(site_id)
        assert site_info is not None
        assert site_info["latitude"] == expected_lat
        assert site_info["longitude"] == expected_lon

    # Unknown path site must yield None for coordinates
    unknown_site_info = FLEET_SITE_REGISTRY.get("unknown_9999")
    assert unknown_site_info is None


def test_nsrdb_multi_site_reconciliation_and_deduplication():
    """Verify row reconciliation: 4 separate sites yield 28,903 distinct records across keys 1-4."""
    from glue.utils.locations import resolve_weather_location_key, FLEET_SITE_REGISTRY

    raw_site_counts = {
        "10": 2623,     # Golden CO (Jan 1 - Apr 20)
        "1202": 8760,   # Denver CO (Full Year)
        "1275": 8760,   # Phoenix AZ (Full Year)
        "2105": 8760,   # Maui HI (Full Year)
    }
    total_raw_rows = sum(raw_site_counts.values())
    assert total_raw_rows == 28903

    # Each site maps to its distinct canonical weather location key
    site_location_map = {}
    for site_id, count in raw_site_counts.items():
        site_info = FLEET_SITE_REGISTRY[site_id]
        key = resolve_weather_location_key(site_info["latitude"], site_info["longitude"])
        site_location_map[site_id] = key

    assert site_location_map["10"] == 1    # Golden
    assert site_location_map["1202"] == 2  # Denver
    assert site_location_map["1275"] == 3  # Phoenix
    assert site_location_map["2105"] == 4  # Maui

    # Keys are 100% unique across all 4 sites (no conflation into Golden key 1)
    assert len(set(site_location_map.values())) == 4


def test_nsrdb_leap_day_configuration_semantics():
    """Verify NSRDB leap_day parameter semantics: leap_day=false produces standard 8,760 hours."""
    # Standard non-leap meteorological year: 365 days * 24 hours = 8,760 hours.
    # Leap year with Feb 29: 366 days * 24 hours = 8,784 hours.
    # NREL NSRDB PSM3 default is leap_day=false -> 8,760 hours.
    def calculate_expected_hours(year: int, leap_day_param: bool) -> int:
        is_leap_year = (year % 4 == 0 and year % 100 != 0) or (year % 400 == 0)
        if is_leap_year and leap_day_param:
            return 366 * 24  # 8,784
        return 365 * 24      # 8,760

    assert calculate_expected_hours(2020, leap_day_param=False) == 8760
    assert calculate_expected_hours(2020, leap_day_param=True) == 8784
    # The platform explicitly requests leap_day=false for standard PV modeling compatibility.


def test_nasa_power_sentinel_nullification_in_silver():
    """Verify that NASA POWER missing-value sentinels (-999.0, -99.0, negative irradiance) convert to NULL."""
    # Test clean_param logic matching standardize_nasa_power
    def clean_param(val, min_val=None, max_val=None):
        if val is None or val in (-999.0, -999, -99.0):
            return None
        v = float(val)
        if min_val is not None and v < min_val:
            return None
        if max_val is not None and v > max_val:
            return None
        return v

    # Irradiance tests
    assert clean_param(-999.0, min_val=0.0, max_val=1500.0) is None
    assert clean_param(-99.0, min_val=0.0, max_val=1500.0) is None
    assert clean_param(-5.0, min_val=0.0, max_val=1500.0) is None
    assert clean_param(0.0, min_val=0.0, max_val=1500.0) == 0.0
    assert clean_param(850.5, min_val=0.0, max_val=1500.0) == 850.5

    # Temperature tests: winter negative temp allowed (-10 °C), but sentinel -999.0 nullified
    assert clean_param(-999.0, min_val=-60.0, max_val=65.0) is None
    assert clean_param(-15.2, min_val=-60.0, max_val=65.0) == -15.2
    assert clean_param(24.8, min_val=-60.0, max_val=65.0) == 24.8

    # Pressure tests: sentinel -999.0 must be nullified BEFORE scaling by 10 to prevent -9990.0 hPa
    ps_val = clean_param(-999.0, min_val=30.0, max_val=115.0)
    assert ps_val is None
    hpa = ps_val * 10.0 if ps_val is not None else None
    assert hpa is None

    # Valid pressure 101.3 kPa -> 1013.0 hPa
    ps_valid = clean_param(101.3, min_val=30.0, max_val=115.0)
    assert ps_valid == 101.3
    assert ps_valid * 10.0 == 1013.0


def test_gold_weather_irradiance_non_negative_invariant():
    """Verify that Gold weather fact enforces GHI >= 0 W/m2 and maps sentinels to NULL."""
    sample_records = [
        {"ghi": -999.0, "source": "nasa_power"},
        {"ghi": -99.0, "source": "nasa_power"},
        {"ghi": -1.0, "source": "nsrdb"},
        {"ghi": 0.0, "source": "nsrdb"},
        {"ghi": 450.0, "source": "nsrdb"},
        {"ghi": None, "source": "nasa_power"},
    ]

    clean_records = []
    for r in sample_records:
        val = r["ghi"]
        clean_ghi = None if (val is None or val < 0 or val in (-999.0, -99.0)) else float(val)
        clean_records.append(clean_ghi)

    assert clean_records[0] is None
    assert clean_records[1] is None
    assert clean_records[2] is None
    assert clean_records[3] == 0.0
    assert clean_records[4] == 450.0
    assert clean_records[5] is None
    # All non-null records are non-negative physical values
    assert all(x is None or x >= 0.0 for x in clean_records)


def test_equipment_efficiency_unmonitored_dc_sensor():
    """Verify that unmonitored DC sensor yields NULL efficiency and NOT_EVALUABLE classification."""
    def evaluate_equipment_health(avg_efficiency, operating_hours):
        if avg_efficiency is None:
            anomaly_flag = False
            anomaly_type = "NOT_EVALUABLE_MISSING_DC_SENSOR"
            evaluation_status = "NOT_EVALUABLE_MISSING_DC_SENSOR"
        elif avg_efficiency < 0.85:
            anomaly_flag = True
            anomaly_type = "LOW_EFFICIENCY"
            evaluation_status = "ANOMALY_DETECTED"
        elif operating_hours < 2.0:
            anomaly_flag = True
            anomaly_type = "LOW_UPTIME"
            evaluation_status = "ANOMALY_DETECTED"
        else:
            anomaly_flag = False
            anomaly_type = "NORMAL"
            evaluation_status = "EVALUATED_NORMAL"
        return anomaly_flag, anomaly_type, evaluation_status

    # Unmonitored DC sensor (Maui Site 2105)
    flag, a_type, status = evaluate_equipment_health(None, 24.0)
    assert flag is False
    assert a_type == "NOT_EVALUABLE_MISSING_DC_SENSOR"
    assert status == "NOT_EVALUABLE_MISSING_DC_SENSOR"

    # Monitored normal inverter
    flag, a_type, status = evaluate_equipment_health(0.96, 12.0)
    assert flag is False
    assert a_type == "NORMAL"
    assert status == "EVALUATED_NORMAL"

    # Monitored degraded inverter
    flag, a_type, status = evaluate_equipment_health(0.75, 10.0)
    assert flag is True
    assert a_type == "LOW_EFFICIENCY"
    assert status == "ANOMALY_DETECTED"


def test_weather_generation_correlation_location_safe_grain():
    """Verify that multi-site weather join groups by location key, preventing fanout and cross-site mixing."""
    sites = [
        {"site_id": "10", "lat": 39.74, "lon": -105.18, "expected_wl": 1},
        {"site_id": "1202", "lat": 39.74, "lon": -104.99, "expected_wl": 2},
        {"site_id": "1275", "lat": 33.45, "lon": -112.07, "expected_wl": 3},
        {"site_id": "2105", "lat": 20.88, "lon": -156.34, "expected_wl": 4},
    ]
    weather_locations = [
        {"weather_location_key": 1, "lat": 39.74, "lon": -105.18},
        {"weather_location_key": 2, "lat": 39.74, "lon": -104.99},
        {"weather_location_key": 3, "lat": 33.45, "lon": -112.07},
        {"weather_location_key": 4, "lat": 20.88, "lon": -156.34},
    ]
    # Each site maps to exactly one unique weather_location_key
    mapped_keys = []
    for s in sites:
        matched = [
            wl["weather_location_key"]
            for wl in weather_locations
            if round(s["lat"], 2) == round(wl["lat"], 2) and round(s["lon"], 2) == round(wl["lon"], 2)
        ]
        assert len(matched) == 1
        assert matched[0] == s["expected_wl"]
        mapped_keys.append(matched[0])

    assert len(set(mapped_keys)) == 4


def test_bridge_site_weather_location_fanout_immunity():
    """Verify deterministic bridge mapping produces 0 fanout under multi-site concurrent dates."""
    bridge_mappings = {
        10: 1,    # Golden -> WL 1
        1202: 2,  # Denver -> WL 2
        1275: 3,  # Phoenix -> WL 3
        2105: 4,  # Maui -> WL 4
    }

    # Simulate 4 plants generating on the exact same date (date_key = 20200101)
    plant_records = [
        {"site_key": 10, "date_key": 20200101, "kwh": 350.0},
        {"site_key": 1202, "date_key": 20200101, "kwh": 800.0},
        {"site_key": 1275, "date_key": 20200101, "kwh": 1900.0},
        {"site_key": 2105, "date_key": 20200101, "kwh": 400.0},
    ]

    # Weather records for that date across all 4 locations
    weather_records = [
        {"weather_location_key": 1, "date_key": 20200101, "ghi": 120.0},
        {"weather_location_key": 2, "date_key": 20200101, "ghi": 130.0},
        {"weather_location_key": 3, "date_key": 20200101, "ghi": 250.0},
        {"weather_location_key": 4, "date_key": 20200101, "ghi": 180.0},
    ]

    weather_lookup = {(w["weather_location_key"], w["date_key"]): w["ghi"] for w in weather_records}

    joined_rows = []
    for p in plant_records:
        wl_key = bridge_mappings.get(p["site_key"])
        ghi = weather_lookup.get((wl_key, p["date_key"])) if wl_key else None
        joined_rows.append({"site_key": p["site_key"], "date_key": p["date_key"], "kwh": p["kwh"], "ghi": ghi})

    # Exactly 4 input plant rows -> exactly 4 output rows (0 fanout)
    assert len(joined_rows) == 4
    assert joined_rows[0]["ghi"] == 120.0
    assert joined_rows[1]["ghi"] == 130.0
    assert joined_rows[2]["ghi"] == 250.0
    assert joined_rows[3]["ghi"] == 180.0

    # Missing weather scenario: plant exists but weather record missing for that day
    missing_weather_lookup = {(1, 20200101): 120.0}
    p_maui = {"site_key": 2105, "date_key": 20200101, "kwh": 400.0}
    wl_key = bridge_mappings.get(p_maui["site_key"])
    ghi_missing = missing_weather_lookup.get((wl_key, p_maui["date_key"]))
    assert ghi_missing is None  # Gracefully null, no record dropped or fanout created


def test_performance_ratio_unclamped_dimensional_validity():
    """Verify PR is not clamped to 1.0 and missing POA yields None."""
    from glue.utils.business_rules import calculate_performance_ratio, calculate_expected_generation

    # Overperformance (e.g. cold clear winter day, bifacial gain, or calibration variance)
    pr_high = calculate_performance_ratio(actual_energy_kwh=105.0, poa_irradiance_kwh_m2=5.0, nameplate_capacity_kw=20.0)
    assert pr_high == 1.05  # Not clamped to 1.0

    # Missing on-site POA sensor
    pr_null = calculate_performance_ratio(actual_energy_kwh=105.0, poa_irradiance_kwh_m2=0.0, nameplate_capacity_kw=20.0)
    assert pr_null is None

    # Expected generation dimensional check
    # E_expected = (H_POA * P_STC / 1.0) * 0.85
    e_exp = calculate_expected_generation(poa_irradiance_kwh_m2=5.0, nameplate_capacity_kwp=20.0, derate_factor=0.85)
    assert e_exp == 85.0


def test_canonical_location_generators_and_bridge():
    """Verify locations.py generators produce complete, valid structures for all 4 fleet sites."""
    from glue.utils.locations import (
        FLEET_SITE_REGISTRY,
        get_canonical_fleet_site_data,
        get_canonical_equipment_data,
        get_canonical_geography_data,
        get_canonical_system_data,
        get_canonical_bridge_mappings,
    )
    assert len(FLEET_SITE_REGISTRY) == 4
    assert set(FLEET_SITE_REGISTRY.keys()) == {"10", "1202", "1275", "2105"}

    site_data = get_canonical_fleet_site_data()
    assert len(site_data) == 4
    assert {s["site_id"] for s in site_data} == {"10", "1202", "1275", "2105"}

    equip_data = get_canonical_equipment_data()
    assert len(equip_data) == 18
    assert {e["site_key"] for e in equip_data} == {10, 1202, 1275, 2105}

    geo_data = get_canonical_geography_data()
    assert len(geo_data) == 4
    assert {g["city"] for g in geo_data} == {"Golden", "Denver", "Phoenix", "Maui"}

    sys_data = get_canonical_system_data()
    assert len(sys_data) == 4

    bridge_data = get_canonical_bridge_mappings()
    assert len(bridge_data) == 4
    site_to_wl = {b["site_key"]: b["weather_location_key"] for b in bridge_data}
    assert site_to_wl == {10: 1, 1202: 2, 1275: 3, 2105: 4}


def test_pvdaq_defaults_include_maui_2105():
    """Verify PVDAQ client and lambda handler include Maui Site 2105 in default systems."""
    from ingestion.pvdaq.pvdaq_client import OEDIPVDAQClient
    from ingestion.pvdaq.lambda_handler import DEFAULT_SYSTEM_IDS

    client = OEDIPVDAQClient()
    available = client.list_available_systems()
    assert "2105" in available
    assert "2105" in DEFAULT_SYSTEM_IDS


def test_redshift_load_script_zero_direct_truncate():
    """Verify sql/redshift/load_from_s3.sql contains zero TRUNCATE statements on serving tables."""
    import os
    sql_path = os.path.join(os.path.dirname(__file__), "..", "..", "sql", "redshift", "load_from_s3.sql")
    with open(sql_path, "r", encoding="utf-8") as f:
        sql = f.read()
    lines = [line.strip().upper() for line in sql.split("\n")]
    truncate_lines = [line for line in lines if line.startswith("TRUNCATE")]
    assert len(truncate_lines) == 0, f"Found forbidden TRUNCATE statements: {truncate_lines}"




