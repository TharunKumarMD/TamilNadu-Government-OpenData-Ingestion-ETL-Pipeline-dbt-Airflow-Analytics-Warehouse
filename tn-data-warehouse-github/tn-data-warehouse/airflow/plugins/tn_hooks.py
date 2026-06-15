"""
Custom Airflow hooks for Tamil Nadu Open Data sources.
Provides reusable connection helpers for DAGs.
"""

from airflow.hooks.base import BaseHook
import requests
import os


class DataGovInHook(BaseHook):
    """
    Hook for data.gov.in API.
    Wraps authentication and pagination into a reusable session.
    """

    conn_name_attr = "data_gov_conn_id"
    default_conn_name = "data_gov_in_default"
    conn_type = "http"
    hook_name = "data.gov.in"

    def __init__(self, conn_id: str = default_conn_name):
        super().__init__()
        self.conn_id = conn_id

    def get_session(self) -> requests.Session:
        session = requests.Session()
        adapter = requests.adapters.HTTPAdapter(max_retries=3)
        session.mount("https://", adapter)
        session.headers.update({
            "User-Agent": "TN-DataWarehouse/1.0",
            "api-key": os.environ.get("DATA_GOV_API_KEY", ""),
        })
        return session

    def fetch_resource(self, resource_id: str, filters: dict = None, limit: int = 5000) -> list:
        """Fetch all records for a data.gov.in resource ID with auto-pagination."""
        session = self.get_session()
        base_url = f"https://api.data.gov.in/resource/{resource_id}"
        all_records = []
        offset = 0

        while True:
            params = {"format": "json", "limit": limit, "offset": offset}
            if filters:
                params.update(filters)

            resp = session.get(base_url, params=params, timeout=30)
            resp.raise_for_status()
            data = resp.json()
            records = data.get("records", [])

            if not records:
                break

            all_records.extend(records)
            offset += limit

            if offset >= data.get("total", 0):
                break

        return all_records
