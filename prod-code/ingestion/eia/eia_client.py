"""EIA v2 API client for monthly electric power operational data."""
import logging
from typing import List, Dict, Any, Optional

from ingestion.base_api_client import BaseAPIClient

logger = logging.getLogger(__name__)


class EIAClient(BaseAPIClient):
    """Client for US EIA Open Data API v2."""

    def __init__(self, api_key: str, **kwargs):
        super().__init__(base_url="https://api.eia.gov/v2/", **kwargs)
        self.api_key = api_key

    def fetch_solar_generation(
        self,
        start_period: str,
        end_period: str,
        max_records: Optional[int] = None
    ) -> List[Dict[str, Any]]:
        """
        Fetch monthly solar generation data with offset pagination.
        
        Args:
            start_period: YYYY-MM
            end_period: YYYY-MM
            max_records: Maximum total records to retrieve (default: unlimited)
            
        Returns:
            List of dictionary records from response.data.
        """
        endpoint = "electricity/electric-power-operational-data/data/"
        params = {
            "api_key": self.api_key,
            "frequency": "monthly",
            "data[]": "generation",
            "facets[fueltypeid][]": "SUN",
            "start": start_period,
            "end": end_period,
            "offset": 0,
            "length": 5000,
        }

        results: List[Dict[str, Any]] = []
        while True:
            response = self.get(endpoint, params=params)
            data = response.json()
            page_data = data.get("response", {}).get("data", [])
            results.extend(page_data)

            if max_records and len(results) >= max_records:
                results = results[:max_records]
                break

            if len(page_data) < 5000:
                break

            params["offset"] += 5000

        return results

    def fetch_electricity_prices(
        self,
        state: str,
        start_period: str,
        end_period: str
    ) -> List[Dict[str, Any]]:
        """
        Fetch monthly average retail electricity price data by state.
        
        Endpoint: electricity/retail-sales/data/
        """
        endpoint = "electricity/retail-sales/data/"
        params = {
            "api_key": self.api_key,
            "frequency": "monthly",
            "data[]": "price",
            "facets[stateid][]": state,
            "start": start_period,
            "end": end_period,
            "offset": 0,
            "length": 5000,
        }
        response = self.get(endpoint, params=params)
        data = response.json()
        return data.get("response", {}).get("data", [])
