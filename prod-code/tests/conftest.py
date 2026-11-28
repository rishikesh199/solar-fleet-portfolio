"""Pytest configuration and shared fixtures for unit and integration testing."""
import json
import pytest
from unittest.mock import MagicMock


@pytest.fixture
def sample_site_metadata():
    """Sample PVDAQ fleet site metadata."""
    return [
        {
            "site_id": "10",
            "site_name": "NREL_RSF",
            "city": "Golden",
            "state": "CO",
            "latitude": 39.74,
            "longitude": -105.18,
            "nameplate_capacity_kw": 100.0,
            "module_type": "Monocrystalline",
            "tracking_type": "Fixed",
            "tilt_deg": 20.0,
            "azimuth_deg": 180.0,
            "install_date": "2010-06-01"
        },
        {
            "site_id": "1202",
            "site_name": "DENVER_ROOFTOP",
            "city": "Denver",
            "state": "CO",
            "latitude": 39.7392,
            "longitude": -104.9903,
            "nameplate_capacity_kw": 250.0,
            "module_type": "Polycrystalline",
            "tracking_type": "Fixed",
            "tilt_deg": 15.0,
            "azimuth_deg": 180.0,
            "install_date": "2015-09-15"
        },
        {
            "site_id": "1275",
            "site_name": "PHOENIX_COMMERCIAL",
            "city": "Phoenix",
            "state": "AZ",
            "latitude": 33.4484,
            "longitude": -112.0740,
            "nameplate_capacity_kw": 500.0,
            "module_type": "Monocrystalline",
            "tracking_type": "Single-Axis",
            "tilt_deg": 0.0,
            "azimuth_deg": 180.0,
            "install_date": "2018-03-20"
        }
    ]


@pytest.fixture
def sample_pvdaq_records():
    """Synthetic test fixture representing wide PVDAQ telemetry readings (site 10, Golden CO)."""
    return [
        {
            "SiteID": "10",
            "Date-Time": "2023-06-01 12:00:00",
            "ac_power": "85500",  # Watts
            "dc_power": "90000",  # Watts
            "poa_irradiance": "950.5",  # W/m2
            "ambient_temp": "28.5"
        },
        {
            "SiteID": "10",
            "Date-Time": "2023-06-01 12:15:00",
            "ac_power": "87200",
            "dc_power": "91500",
            "poa_irradiance": "965.0",
            "ambient_temp": "29.0"
        },
        {
            "SiteID": "10",
            "Date-Time": "2023-06-01 12:30:00",
            "ac_power": "86000",
            "dc_power": "90800",
            "poa_irradiance": "960.0",
            "ambient_temp": "29.2"
        }
    ]


@pytest.fixture
def sample_openedi_eav_records():
    """Documented sample fixture conforming to NREL OpenEDI PVDAQ EAV schema.
    
    Fields:
      - system_id: numeric string system identifier
      - measured_on: timestamp string
      - metric_id: metric sensor code or name
      - value: numeric measurement
    """
    return [
        {"system_id": "10", "measured_on": "2023-06-01 12:00:00", "metric_id": "ac_power", "value": 85500.0},
        {"system_id": "10", "measured_on": "2023-06-01 12:00:00", "metric_id": "dc_power", "value": 90000.0},
        {"system_id": "10", "measured_on": "2023-06-01 12:00:00", "metric_id": "poa_irradiance", "value": 950.5},
        {"system_id": "10", "measured_on": "2023-06-01 12:00:00", "metric_id": "ambient_temp", "value": 28.5},
        {"system_id": "10", "measured_on": "2023-06-01 12:15:00", "metric_id": "ac_power", "value": 87200.0},
        {"system_id": "10", "measured_on": "2023-06-01 12:15:00", "metric_id": "dc_power", "value": 91500.0},
    ]


@pytest.fixture
def sample_nsrdb_csv_lines():
    """Sample raw NSRDB CSV with metadata headers."""
    return [
        "Source,Location ID,City,State,Country,Latitude,Longitude,Time Zone,Elevation",
        "NSRDB,10,Golden,CO,United States,39.74,-105.18,-7,1829",
        "Year,Month,Day,Hour,Minute,GHI,DNI,DHI,Temperature,Wind Speed,Relative Humidity,Pressure",
        "2023,6,1,12,0,950,850,150,28.5,3.2,25.0,815",
        "2023,6,1,13,0,920,820,160,29.1,3.5,24.0,814"
    ]


@pytest.fixture
def sample_nasa_power_payload():
    """Sample NASA POWER API hourly GeoJSON payload."""
    return {
        "type": "Feature",
        "geometry": {"type": "Point", "coordinates": [-105.18, 39.74, 1829.0]},
        "properties": {
            "parameter": {
                "ALLSKY_SFC_SW_DWN": {"2023060112": 940.0, "2023060113": 910.0},
                "CLRSKY_SFC_SW_DWN": {"2023060112": 980.0, "2023060113": 950.0},
                "T2M": {"2023060112": 28.0, "2023060113": 28.8},
                "WS2M": {"2023060112": 3.1, "2023060113": 3.4},
                "PS": {"2023060112": 81.5, "2023060113": 81.4}
            }
        }
    }


@pytest.fixture
def sample_eia_payload():
    """Sample EIA API v2 JSON response."""
    return {
        "response": {
            "total": 2,
            "dateFormat": "YYYY-MM",
            "frequency": "monthly",
            "data": [
                {
                    "period": "2023-06",
                    "stateDescription": "Colorado",
                    "state": "CO",
                    "fueltypeid": "SUN",
                    "generation": 345000,
                    "units": "thousand megawatthours"
                },
                {
                    "period": "2023-06",
                    "stateDescription": "Arizona",
                    "state": "AZ",
                    "fueltypeid": "SUN",
                    "generation": 650000,
                    "units": "thousand megawatthours"
                }
            ]
        }
    }


@pytest.fixture
def temp_s3_path(tmp_path):
    """Temporary local directory pretending to be S3 prefix."""
    return str(tmp_path)


@pytest.fixture
def in_memory_s3():
    """In-memory mock S3 client for integration testing."""
    storage = {}

    mock_client = MagicMock()

    def put_object(Bucket, Key, Body, **kwargs):
        if hasattr(Body, "read"):
            data = Body.read()
        elif isinstance(Body, str):
            data = Body.encode("utf-8")
        else:
            data = Body
        storage[(Bucket, Key)] = data
        return {"ETag": '"mock-etag"'}

    def get_object(Bucket, Key):
        if (Bucket, Key) not in storage:
            raise KeyError(f"NoSuchKey: {Key}")
        body = MagicMock()
        body.read.return_value = storage[(Bucket, Key)]
        return {"Body": body}

    def list_objects_v2(Bucket, Prefix="", **kwargs):
        matching = [
            {"Key": k, "Size": len(v)}
            for (b, k), v in storage.items()
            if b == Bucket and k.startswith(Prefix)
        ]
        return {"Contents": matching, "KeyCount": len(matching), "IsTruncated": False}

    def head_object(Bucket, Key, **kwargs):
        if (Bucket, Key) not in storage:
            raise KeyError(f"NoSuchKey: {Key}")
        return {"ContentLength": len(storage[(Bucket, Key)])}

    mock_client.put_object.side_effect = put_object
    mock_client.get_object.side_effect = get_object
    mock_client.list_objects_v2.side_effect = list_objects_v2
    mock_client.head_object.side_effect = head_object
    mock_client._storage = storage
    return mock_client
