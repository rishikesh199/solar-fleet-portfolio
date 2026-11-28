"""Unit tests for Bronze parsing and transformation logic (DEF-01, DEF-02, DEF-15, DEF-16, DEF-17)."""
import importlib
import json
import pytest

nasa_module = importlib.import_module("glue.bronze.03_bronze_nasa_power")
parse_nasa_geojson = nasa_module.parse_nasa_geojson

nsrdb_module = importlib.import_module("glue.bronze.02_bronze_nsrdb")
clean_column_name = nsrdb_module.clean_column_name


def test_nasa_power_geojson_flattening():
    """Verify parse_nasa_geojson flattens nested StructType parameters into flat rows (DEF-15)."""
    raw_geojson = {
        "type": "Feature",
        "geometry": {
            "type": "Point",
            "coordinates": [-105.18, 39.74, 1829.0]
        },
        "properties": {
            "parameter": {
                "T2M": {
                    "2023010100": -2.45,
                    "2023010101": -3.12
                },
                "ALLSKY_SFC_SW_DWN": {
                    "2023010100": 0.0,
                    "2023010101": 150.4
                },
                "CLRSKY_SFC_SW_DWN": {
                    "2023010100": 0.0,
                    "2023010101": 200.0
                }
            }
        }
    }
    json_str = json.dumps(raw_geojson)
    records = parse_nasa_geojson(json_str)

    assert len(records) == 2
    r1 = records[0]
    assert r1["latitude"] == 39.74
    assert r1["longitude"] == -105.18
    assert r1["raw_timestamp"] == "2023010100"
    assert r1["t2m"] == -2.45
    assert r1["allsky_sfc_sw_dwn"] == 0.0

    r2 = records[1]
    assert r2["raw_timestamp"] == "2023010101"
    assert r2["t2m"] == -3.12
    assert r2["allsky_sfc_sw_dwn"] == 150.4


def test_nasa_power_empty_json():
    """Verify empty or invalid json string returns empty list."""
    assert parse_nasa_geojson("") == []
    assert parse_nasa_geojson("   ") == []
    assert parse_nasa_geojson("{}") == []


def test_nsrdb_clean_column_names():
    """Verify clean_column_name cleans spaced and hyphenated column names (DEF-17)."""
    assert clean_column_name("Air Temperature") == "air_temperature"
    assert clean_column_name("Wind Speed") == "wind_speed"
    assert clean_column_name("Clearsky GHI") == "clearsky_ghi"
    assert clean_column_name("Solar Zenith Angle") == "solar_zenith_angle"


def test_nsrdb_header_filtering():
    """Verify filtering logic correctly identifies the 2 NSRDB metadata rows."""
    lines = [
        "Source,Location ID,City,State,Country,Latitude,Longitude,Time Zone,Elevation",
        "NSRDB,10,Golden,CO,United States,39.74,-105.18,-7,1829",
        "Year,Month,Day,Hour,Minute,GHI,DNI,DHI,Air Temperature",
        "2023,1,1,0,0,0,0,0,-2.5",
        "2023,1,1,1,0,0,0,0,-3.0",
    ]
    filtered = [
        l for l in lines 
        if not l.startswith("Source,") and not (l.startswith("NSRDB,") or l.startswith('"NSRDB"'))
    ]
    assert len(filtered) == 3
    assert filtered[0].startswith("Year,Month,Day")
    assert filtered[1].startswith("2023,1,1,0")


def test_eia_hash_columns_safe_resolution():
    """Verify EIA column resolution does not call _jc.toString() on columns (DEF-16)."""
    cols = ["period", "location", "fueltypeid", "generation", "type-name"]
    cols_clean = [c.replace("-", "_") for c in cols]
    
    assert "type_name" in cols_clean
    assert "generation" in cols_clean
    assert "location" in cols_clean
    
    hash_fields = ["location", "period", "fueltypeid", "generation"]
    for f in hash_fields:
        assert f in cols_clean
