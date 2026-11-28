"""NASA POWER API client for hourly meteorology data."""
import logging
from typing import Dict, Any, Optional

from ingestion.base_api_client import BaseAPIClient

logger = logging.getLogger(__name__)


class NASAPowerClient(BaseAPIClient):
    """Client for NASA POWER Hourly Point REST API."""

    def __init__(self, **kwargs):
        super().__init__(base_url="https://power.larc.nasa.gov/api/temporal/", **kwargs)

    def fetch_hourly(
        self,
        latitude: float,
        longitude: float,
        start_date: str,
        end_date: str,
        parameters: Optional[str] = None
    ) -> Dict[str, Any]:
        """
        Fetch hourly meteorology data from NASA POWER.
        
        Args:
            latitude: Target latitude
            longitude: Target longitude
            start_date: YYYYMMDD
            end_date: YYYYMMDD
            parameters: Comma-separated list of parameter codes
            
        Returns:
            Dict containing GeoJSON Feature response from NASA POWER.
        """
        endpoint = "hourly/point"
        if parameters is None:
            parameters = "T2M,ALLSKY_SFC_SW_DWN,CLRSKY_SFC_SW_DWN,WS2M,WS10M,WD2M,RH2M,PRECTOTCORR,PS"

        params = {
            "parameters": parameters,
            "community": "RE",
            "longitude": longitude,
            "latitude": latitude,
            "start": start_date,
            "end": end_date,
            "format": "JSON",
            "time-standard": "UTC",
        }

        response = self.get(endpoint, params=params)
        return response.json()
