"""Unit tests for BaseAPIClient retry, rate limit, timeout, and error handling."""
import time
import pytest
from unittest.mock import Mock, patch
import requests
from requests.exceptions import Timeout, ConnectionError

from ingestion.base_api_client import (
    BaseAPIClient, 
    NonRetryableError, 
    RetryableError,
    APIClientError
)

class ConcreteAPIClient(BaseAPIClient):
    """Concrete implementation for testing."""
    def paginate(self, endpoint, params=None):
        pass

def test_retry_on_500(monkeypatch):
    client = ConcreteAPIClient(base_url="https://api.example.com", max_retries=3, backoff_factor=0.01)
    
    # Mock requests.Session.request to fail with 500 twice then return 200
    mock_resp_500 = Mock(status_code=500)
    http_err = requests.exceptions.HTTPError(response=mock_resp_500)
    mock_resp_500.raise_for_status.side_effect = http_err
    
    mock_resp_200 = Mock(status_code=200, headers={"Content-Type": "text/plain"})
    mock_resp_200.raise_for_status.return_value = None

    responses = [mock_resp_500, mock_resp_500, mock_resp_200]
    mock_request = Mock(side_effect=responses)
    monkeypatch.setattr(client._session, "request", mock_request)

    response = client._execute_request("GET", "data")
    assert response.status_code == 200
    assert mock_request.call_count == 3
    assert client.metrics.request_count == 3
    assert client.metrics.success_count == 1
    assert client.metrics.failure_count == 2

def test_retry_on_429_with_retry_after(monkeypatch):
    client = ConcreteAPIClient(base_url="https://api.example.com", max_retries=2, backoff_factor=0.01)

    mock_resp_429 = Mock(status_code=429, headers={"Retry-After": "0"})
    mock_resp_200 = Mock(status_code=200, headers={"Content-Type": "text/plain"})
    mock_resp_200.raise_for_status.return_value = None

    mock_request = Mock(side_effect=[mock_resp_429, mock_resp_200])
    monkeypatch.setattr(client._session, "request", mock_request)

    response = client._execute_request("GET", "endpoint")
    assert response.status_code == 200
    assert mock_request.call_count == 2

def test_no_retry_on_400(monkeypatch):
    client = ConcreteAPIClient(base_url="https://api.example.com", max_retries=3, backoff_factor=0.01)

    mock_resp_400 = Mock(status_code=400)
    mock_resp_400.raise_for_status.side_effect = requests.exceptions.HTTPError(response=mock_resp_400)
    mock_request = Mock(return_value=mock_resp_400)
    monkeypatch.setattr(client._session, "request", mock_request)

    with pytest.raises(NonRetryableError):
        client._execute_request("GET", "endpoint")
    
    # 400 is not retryable, so exactly 1 call was made
    assert mock_request.call_count == 1

def test_max_retries_exhausted_raises(monkeypatch):
    client = ConcreteAPIClient(base_url="https://api.example.com", max_retries=2, backoff_factor=0.01)

    mock_resp_503 = Mock(status_code=503)
    mock_resp_503.raise_for_status.side_effect = requests.exceptions.HTTPError(response=mock_resp_503)
    mock_request = Mock(return_value=mock_resp_503)
    monkeypatch.setattr(client._session, "request", mock_request)

    with pytest.raises(RetryableError):
        client._execute_request("GET", "endpoint")

    assert mock_request.call_count == 3  # initial + 2 retries

def test_timeout_handling(monkeypatch):
    client = ConcreteAPIClient(base_url="https://api.example.com", max_retries=1, backoff_factor=0.01)

    mock_request = Mock(side_effect=Timeout("Connection timed out"))
    monkeypatch.setattr(client._session, "request", mock_request)

    with pytest.raises(RetryableError):
        client._execute_request("GET", "endpoint")
    
    assert mock_request.call_count == 2

def test_malformed_json_handling(monkeypatch):
    client = ConcreteAPIClient(base_url="https://api.example.com", max_retries=1, backoff_factor=0.01)

    mock_resp = Mock(status_code=200, headers={"Content-Type": "application/json"})
    mock_resp.raise_for_status.return_value = None
    mock_resp.json.side_effect = ValueError("Invalid JSON")
    monkeypatch.setattr(client._session, "request", Mock(return_value=mock_resp))

    with pytest.raises(NonRetryableError) as exc_info:
        client._execute_request("GET", "json-data")
    assert "Invalid JSON response" in str(exc_info.value)


def test_subclass_instantiations():
    """Verify that all API client subclasses instantiate without abstract method errors (DEF-05)."""
    from ingestion.nrel_nsrdb.nsrdb_client import NSRDBClient
    from ingestion.nasa_power.nasa_power_client import NASAPowerClient
    from ingestion.eia.eia_client import EIAClient
    from ingestion.pvdaq.pvdaq_client import PVDAQClient

    nsrdb = NSRDBClient(api_key="test-key")
    assert nsrdb.api_key == "test-key"

    nasa = NASAPowerClient()
    assert nasa.base_url.startswith("https://power.larc.nasa.gov")

    eia = EIAClient(api_key="test-key")
    assert eia.api_key == "test-key"

    pvdaq = PVDAQClient(api_key="test-key")
    assert pvdaq.api_key == "test-key"


def test_nsrdb_fetch_raw_csv_success(monkeypatch):
    """Verify NSRDBClient handles API downloadUrl flow with requests (DEF-06)."""
    from ingestion.nrel_nsrdb.nsrdb_client import NSRDBClient

    client = NSRDBClient(api_key="mock_key")

    mock_json_resp = Mock(status_code=200, headers={"Content-Type": "application/json"})
    mock_json_resp.json.return_value = {
        "outputs": {"downloadUrl": "https://developer.nrel.gov/mock_download.csv"}
    }
    mock_json_resp.raise_for_status.return_value = None

    csv_payload = "Metadata 1\nMetadata 2\nYear,GHI\n2022,500\n"
    mock_csv_resp = Mock(status_code=200, text=csv_payload, content=csv_payload.encode("utf-8"))
    mock_csv_resp.raise_for_status.return_value = None

    monkeypatch.setattr(client, "get", Mock(return_value=mock_json_resp))
    monkeypatch.setattr(client.session, "get", Mock(return_value=mock_csv_resp))

    csv_text = client.fetch_raw_csv(latitude=39.74, longitude=-105.18, year=2022)
    assert "Metadata 1" in csv_text
    assert "Year,GHI" in csv_text


def test_nasa_power_fetch_hourly_success(monkeypatch):
    """Verify NASAPowerClient fetch_hourly calls endpoint and parses response."""
    from ingestion.nasa_power.nasa_power_client import NASAPowerClient

    client = NASAPowerClient()
    mock_resp = Mock(status_code=200, headers={"Content-Type": "application/json"})
    mock_resp.json.return_value = {
        "properties": {"parameter": {"T2M": {"2023010100": 10.5}}}
    }
    monkeypatch.setattr(client, "get", Mock(return_value=mock_resp))

    res = client.fetch_hourly(latitude=39.74, longitude=-105.18, start_date="20230101", end_date="20230101")
    assert "properties" in res
    assert res["properties"]["parameter"]["T2M"]["2023010100"] == 10.5
    client.get.assert_called_once()
    call_kwargs = client.get.call_args[1]
    assert call_kwargs["params"]["time-standard"] == "UTC"


def test_eia_fetch_solar_generation_pagination(monkeypatch):
    """Verify EIAClient fetch_solar_generation handles pagination properly."""
    from ingestion.eia.eia_client import EIAClient

    client = EIAClient(api_key="mock_key")

    page1 = Mock(status_code=200, headers={"Content-Type": "application/json"})
    page1.json.return_value = {
        "response": {"total": 3, "data": [{"period": "2023-01", "generation": 100}]}
    }
    monkeypatch.setattr(client, "get", Mock(return_value=page1))

    records = client.fetch_solar_generation("2023-01", "2023-01")
    assert len(records) == 1
    assert records[0]["generation"] == 100

