"""Canonical weather location and fleet site registry.

Provides a single source of truth for:
- Fleet site metadata (coordinates, timezones, capacities, engineering specs)
- Weather location metadata (surrogate keys 1-4, bounding boxes, timezones)
- Spatial / coordinate mapping rules across Bronze, Silver, Gold, and Redshift
- Dimensional data generators for dim_site, dim_system, dim_equipment, dim_geography, and bridge_site_weather_location
"""
from typing import Dict, List, Any, Optional

CANONICAL_WEATHER_LOCATIONS: List[Dict[str, Any]] = [
    {
        "weather_location_key": 1,
        "location_id": "LOC_39.74_-105.18",
        "city": "Golden",
        "state": "CO",
        "country": "USA",
        "latitude": 39.74,
        "longitude": -105.18,
        "elevation": 1700.0,
        "timezone_name": "America/Denver",
        "source": "MULTI_SOURCE",
        "lat_min": 39.0,
        "lat_max": 41.0,
        "lon_min": -106.0,
        "lon_max": -105.05,
    },
    {
        "weather_location_key": 2,
        "location_id": "LOC_39.74_-104.99",
        "city": "Denver",
        "state": "CO",
        "country": "USA",
        "latitude": 39.7392,
        "longitude": -104.9903,
        "elevation": 1600.0,
        "timezone_name": "America/Denver",
        "source": "MULTI_SOURCE",
        "lat_min": 39.0,
        "lat_max": 41.0,
        "lon_min": -105.05,
        "lon_max": -104.0,
    },
    {
        "weather_location_key": 3,
        "location_id": "LOC_33.45_-112.07",
        "city": "Phoenix",
        "state": "AZ",
        "country": "USA",
        "latitude": 33.4484,
        "longitude": -112.0740,
        "elevation": 330.0,
        "timezone_name": "America/Phoenix",
        "source": "MULTI_SOURCE",
        "lat_min": 32.0,
        "lat_max": 35.0,
        "lon_min": -113.5,
        "lon_max": -110.0,
    },
    {
        "weather_location_key": 4,
        "location_id": "LOC_20.88_-156.34",
        "city": "Maui",
        "state": "HI",
        "country": "USA",
        "latitude": 20.8841,
        "longitude": -156.3405,
        "elevation": 15.0,
        "timezone_name": "Pacific/Honolulu",
        "source": "MULTI_SOURCE",
        "lat_min": 20.0,
        "lat_max": 22.0,
        "lon_min": -157.5,
        "lon_max": -155.0,
    },
]

FLEET_SITE_REGISTRY: Dict[str, Dict[str, Any]] = {
    "10": {
        "site_key": 10,
        "site_id": "10",
        "site_name": "NREL_RSF",
        "name": "NREL RSF Rooftop",
        "city": "Golden",
        "state": "CO",
        "country": "USA",
        "latitude": 39.74,
        "longitude": -105.18,
        "capacity_kw": 100.0,
        "nameplate_capacity_kw": 100.0,
        "module_type": "Monocrystalline",
        "tracking_type": "Fixed",
        "tilt_deg": 20.0,
        "azimuth_deg": 180.0,
        "install_date": "2010-06-01",
        "tz_offset": -7,
        "timezone": "America/Denver",
        "weather_location_key": 1,
        "system_id": "10",
        "system_name": "NREL RSF Rooftop",
        "system_type": "Commercial Rooftop",
        "equipment_id": "10_inv01",
        "equipment_type": "INVERTER",
        "rated_efficiency": 0.98,
    },
    "1202": {
        "site_key": 1202,
        "site_id": "1202",
        "site_name": "DENVER_ROOFTOP",
        "name": "Denver Solar Canopy",
        "city": "Denver",
        "state": "CO",
        "country": "USA",
        "latitude": 39.7392,
        "longitude": -104.9903,
        "capacity_kw": 250.0,
        "nameplate_capacity_kw": 250.0,
        "module_type": "Polycrystalline",
        "tracking_type": "Fixed",
        "tilt_deg": 15.0,
        "azimuth_deg": 180.0,
        "install_date": "2015-09-15",
        "tz_offset": -7,
        "timezone": "America/Denver",
        "weather_location_key": 2,
        "system_id": "1202",
        "system_name": "Denver Solar Canopy",
        "system_type": "Commercial Canopy",
        "equipment_id": "1202_inv01",
        "equipment_type": "INVERTER",
        "rated_efficiency": 0.975,
    },
    "1275": {
        "site_key": 1275,
        "site_id": "1275",
        "site_name": "PHOENIX_COMMERCIAL",
        "name": "Phoenix Solar Array",
        "city": "Phoenix",
        "state": "AZ",
        "country": "USA",
        "latitude": 33.4484,
        "longitude": -112.0740,
        "capacity_kw": 500.0,
        "nameplate_capacity_kw": 500.0,
        "module_type": "Monocrystalline",
        "tracking_type": "Single-Axis",
        "tilt_deg": 25.0,
        "azimuth_deg": 180.0,
        "install_date": "2018-03-20",
        "tz_offset": -7,
        "timezone": "America/Phoenix",
        "weather_location_key": 3,
        "system_id": "1275",
        "system_name": "Phoenix Solar Array",
        "system_type": "Ground Mount Tracking",
        "equipment_id": "1275_inv01",
        "equipment_type": "INVERTER",
        "rated_efficiency": 0.985,
    },
    "2105": {
        "site_key": 2105,
        "site_id": "2105",
        "site_name": "MAUI_OCEAN_CENTER",
        "name": "Maui Ocean Center PV",
        "city": "Maui",
        "state": "HI",
        "country": "USA",
        "latitude": 20.8841,
        "longitude": -156.3405,
        "capacity_kw": 110.0,
        "nameplate_capacity_kw": 110.0,
        "module_type": "Standard Silicon",
        "tracking_type": "Fixed Tilt",
        "tilt_deg": 21.0,
        "azimuth_deg": 180.0,
        "install_date": "2012-01-01",
        "tz_offset": -10,
        "timezone": "Pacific/Honolulu",
        "weather_location_key": 4,
        "system_id": "2105",
        "system_name": "Maui Ocean Center PV",
        "system_type": "Commercial Ground Mount",
        "equipment_id": "2105_inv01",
        "equipment_type": "INVERTER",
        "rated_efficiency": 0.98,
    },
}


def resolve_weather_location_key(lat: Optional[float], lon: Optional[float]) -> Optional[int]:
    """Deterministically map coordinates to a canonical weather location key using bounded spatial rules.
    
    Rejects ambiguous or unknown coordinates by returning None (never silently defaulting).
    """
    if lat is None or lon is None:
        return None
    for loc in CANONICAL_WEATHER_LOCATIONS:
        if (loc["lat_min"] <= lat <= loc["lat_max"]) and (loc["lon_min"] <= lon <= loc["lon_max"]):
            return loc["weather_location_key"]
    return None


def get_canonical_fleet_site_data() -> List[Dict[str, Any]]:
    """Return site records for dim_site SCD2 table generation."""
    return [
        {
            "site_id": s["site_id"],
            "site_name": s["site_name"],
            "city": s["city"],
            "state": s["state"],
            "latitude": s["latitude"],
            "longitude": s["longitude"],
            "nameplate_capacity_kw": s["nameplate_capacity_kw"],
            "capacity_kw": s["capacity_kw"],
            "module_type": s["module_type"],
            "tracking_type": s["tracking_type"],
            "tilt_deg": s["tilt_deg"],
            "azimuth_deg": s["azimuth_deg"],
            "install_date": s["install_date"],
        }
        for s in FLEET_SITE_REGISTRY.values()
    ]


def get_canonical_equipment_data() -> List[Dict[str, Any]]:
    """Return equipment records for dim_equipment table generation including all Maui Site 2105 streams."""
    base_equip = [
        {"equipment_key": 1, "equipment_id": "10_inv01", "site_key": 10, "equipment_type": "INVERTER", "rated_efficiency": 0.98},
        {"equipment_key": 2, "equipment_id": "1202_inv01", "site_key": 1202, "equipment_type": "INVERTER", "rated_efficiency": 0.975},
        {"equipment_key": 3, "equipment_id": "1275_inv01", "site_key": 1275, "equipment_type": "INVERTER", "rated_efficiency": 0.985},
    ]
    # Add Maui Site 2105 inverters (inv01 through inv11)
    for i in range(1, 12):
        eq_id = f"2105_inv{i:02d}"
        base_equip.append({
            "equipment_key": 3 + i,
            "equipment_id": eq_id,
            "site_key": 2105,
            "equipment_type": "INVERTER",
            "rated_efficiency": 0.98
        })
    # Add auxiliary Maui streams
    aux_streams = [
        (15, "2105_meter_data", "METER", None),
        (16, "2105_environment_1", "WEATHER_SENSOR", None),
        (17, "2105_environment_2", "WEATHER_SENSOR", None),
        (18, "2105_irradiance", "IRRADIANCE_SENSOR", None),
    ]
    for k, eq_id, eq_type, eff in aux_streams:
        base_equip.append({
            "equipment_key": k,
            "equipment_id": eq_id,
            "site_key": 2105,
            "equipment_type": eq_type,
            "rated_efficiency": eff
        })
    return base_equip


def get_canonical_geography_data() -> List[Dict[str, Any]]:
    """Return geography records for dim_geography table generation."""
    return [
        {
            "geography_key": s["site_key"],
            "city": s["city"],
            "state": s["state"],
            "country": s["country"],
            "latitude": s["latitude"],
            "longitude": s["longitude"],
        }
        for s in FLEET_SITE_REGISTRY.values()
    ]


def get_canonical_system_data() -> List[Dict[str, Any]]:
    """Return system records for dim_system table generation."""
    return [
        {
            "system_key": s["site_key"],
            "system_id": s["system_id"],
            "site_key": s["site_key"],
            "system_name": s["system_name"],
            "system_type": s["system_type"],
        }
        for s in FLEET_SITE_REGISTRY.values()
    ]


def get_canonical_bridge_mappings() -> List[Dict[str, Any]]:
    """Return deterministic site-to-weather bridge mappings."""
    return [
        {
            "site_key": int(s["site_key"]),
            "weather_location_key": int(s["weather_location_key"]),
            "mapping_type": "CANONICAL_PROXIMITY",
            "distance_km": 0.0,
            "effective_from": "1970-01-01 00:00:00",
            "effective_to": "9999-12-31 23:59:59",
            "is_current": True,
        }
        for s in FLEET_SITE_REGISTRY.values()
    ]
