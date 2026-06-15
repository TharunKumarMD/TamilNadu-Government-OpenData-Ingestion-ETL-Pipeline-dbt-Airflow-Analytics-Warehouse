"""
Rainfall ingestion loader.

Source: data.gov.in — District-wise Rainfall in Tamil Nadu
API Resource ID: 9ef84268-d588-465a-a308-a864a43d0070

Pulls monthly rainfall (mm) per district per year.
Falls back to bundled CSV if API is unavailable.
"""

import os
import io
import logging
from typing import Optional

import pandas as pd
import requests

from base_loader import BaseLoader

logger = logging.getLogger("rainfall_loader")

# data.gov.in resource ID for TN district rainfall
RESOURCE_ID = "9ef84268-d588-465a-a308-a864a43d0070"
API_BASE = "https://api.data.gov.in/resource"

# Expected column mapping from source → warehouse naming
MONTH_MAP = {
    "jan": "january", "feb": "february", "mar": "march",
    "apr": "april", "may": "may", "jun": "june",
    "jul": "july", "aug": "august", "sep": "september",
    "oct": "october", "nov": "november", "dec": "december",
}

TN_DISTRICTS = [
    "Ariyalur", "Chengalpattu", "Chennai", "Coimbatore", "Cuddalore",
    "Dharmapuri", "Dindigul", "Erode", "Kallakurichi", "Kancheepuram",
    "Kanyakumari", "Karur", "Krishnagiri", "Madurai", "Mayiladuthurai",
    "Nagapattinam", "Namakkal", "Nilgiris", "Perambalur", "Pudukkottai",
    "Ramanathapuram", "Ranipet", "Salem", "Sivaganga", "Tenkasi",
    "Thanjavur", "Theni", "Thoothukudi", "Tiruchirappalli", "Tirunelveli",
    "Tirupathur", "Tiruppur", "Tiruvallur", "Tiruvannamalai", "Tiruvarur",
    "Vellore", "Villupuram", "Virudhunagar",
]


class RainfallLoader(BaseLoader):
    """
    Loads district-wise monthly rainfall data for Tamil Nadu.

    Strategy:
    1. Try data.gov.in API
    2. Fall back to local CSV seed file
    3. Normalize to long format: one row per (district, year, month)
    """

    def __init__(self):
        super().__init__("tn_rainfall")

    def get_target_table(self) -> str:
        return "rainfall_raw"

    def get_upsert_key(self) -> list[str]:
        return ["district_name", "year", "month"]

    def extract(self) -> pd.DataFrame:
        df = self._fetch_from_api()
        if df is None or df.empty:
            logger.warning("API fetch failed — using fallback CSV")
            df = self._fetch_from_csv()
        return df

    def _fetch_from_api(self) -> Optional[pd.DataFrame]:
        try:
            params = {
                "api-key": os.environ.get("DATA_GOV_API_KEY", ""),
                "format": "json",
                "limit": 5000,
                "filters[state]": "Tamil Nadu",
            }
            resp = self.session.get(
                f"{API_BASE}/{RESOURCE_ID}",
                params=params,
                timeout=30,
            )
            resp.raise_for_status()
            data = resp.json()

            if "records" not in data or not data["records"]:
                return None

            return pd.DataFrame(data["records"])

        except (requests.RequestException, KeyError, ValueError) as e:
            logger.warning(f"API error: {e}")
            return None

    def _fetch_from_csv(self) -> pd.DataFrame:
        """
        Fallback: load from seeds/rainfall_sample.csv
        This file is included in the repo with 5 years of sample data.
        """
        seed_path = os.path.join(
            os.path.dirname(__file__),
            "..", "dbt_project", "seeds", "rainfall_sample.csv"
        )
        if not os.path.exists(seed_path):
            raise FileNotFoundError(
                f"Fallback CSV not found at {seed_path}. "
                "Register at data.gov.in and set DATA_GOV_API_KEY."
            )
        return pd.read_csv(seed_path)

    def transform(self, df: pd.DataFrame) -> pd.DataFrame:
        """
        Input: wide format — one row per district/year, columns for each month.
        Output: long format — one row per district/year/month.
        """
        df.columns = [c.strip().lower().replace(" ", "_") for c in df.columns]

        # Standardise district and year columns
        district_col = self._find_col(df, ["district", "district_name"])
        year_col = self._find_col(df, ["year", "annual_year"])

        df = df.rename(columns={district_col: "district_name", year_col: "year"})

        # Filter to TN districts only (some API results include all-India data)
        df["district_name"] = df["district_name"].str.strip().str.title()
        df = df[df["district_name"].isin(TN_DISTRICTS)].copy()

        # Identify month columns
        month_cols = {
            col: MONTH_MAP[col[:3].lower()]
            for col in df.columns
            if col[:3].lower() in MONTH_MAP
        }

        # Melt to long format
        df_long = df.melt(
            id_vars=["district_name", "year"],
            value_vars=list(month_cols.keys()),
            var_name="month_raw",
            value_name="rainfall_mm",
        )

        df_long["month"] = df_long["month_raw"].map(
            lambda c: MONTH_MAP.get(c[:3].lower(), c)
        )
        df_long["month_number"] = df_long["month"].map(
            {m: i + 1 for i, m in enumerate(MONTH_MAP.values())}
        )

        # Type casting
        df_long["year"] = pd.to_numeric(df_long["year"], errors="coerce").astype("Int64")
        df_long["rainfall_mm"] = pd.to_numeric(df_long["rainfall_mm"], errors="coerce")
        df_long["rainfall_mm"] = df_long["rainfall_mm"].clip(lower=0, upper=3000)

        df_long = df_long.dropna(subset=["year", "rainfall_mm"])

        return df_long[
            ["district_name", "year", "month", "month_number", "rainfall_mm"]
        ].reset_index(drop=True)

    @staticmethod
    def _find_col(df: pd.DataFrame, candidates: list[str]) -> str:
        for c in candidates:
            if c in df.columns:
                return c
        raise ValueError(f"Could not find any of {candidates} in columns: {list(df.columns)}")


if __name__ == "__main__":
    loader = RainfallLoader()
    summary = loader.run()
    print(summary)
