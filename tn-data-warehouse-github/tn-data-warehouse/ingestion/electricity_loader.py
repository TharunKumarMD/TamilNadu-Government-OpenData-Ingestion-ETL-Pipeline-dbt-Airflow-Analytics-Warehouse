"""
Electricity consumption ingestion loader.

Source: TNEB / tn.gov.in open data portal
Loads monthly electricity consumption (MU = million units) by district and consumer category.

Consumer categories: Domestic, Commercial, Industrial, Agricultural, Others
"""

import os
import logging
from typing import Optional

import pandas as pd
import requests

from base_loader import BaseLoader

logger = logging.getLogger("electricity_loader")

API_URL = "https://api.data.gov.in/resource/electricity-tn"

CONSUMER_CATEGORIES = {
    "domestic": "Domestic",
    "hut": "Domestic",
    "commercial": "Commercial",
    "industrial": "Industrial",
    "agriculture": "Agricultural",
    "agricultural": "Agricultural",
    "others": "Others",
    "other": "Others",
    "street_light": "Others",
}

MONTH_ORDER = {
    "April": 1, "May": 2, "June": 3, "July": 4, "August": 5,
    "September": 6, "October": 7, "November": 8, "December": 9,
    "January": 10, "February": 11, "March": 12,
}  # Tamil Nadu financial year: April → March


class ElectricityLoader(BaseLoader):

    def __init__(self):
        super().__init__("tn_electricity")

    def get_target_table(self) -> str:
        return "electricity_raw"

    def get_upsert_key(self) -> list[str]:
        return ["district_name", "financial_year", "month", "consumer_category"]

    def extract(self) -> pd.DataFrame:
        df = self._fetch_from_api()
        if df is None or df.empty:
            df = self._load_seed_csv()
        return df

    def _fetch_from_api(self) -> Optional[pd.DataFrame]:
        """
        Attempt live API. Falls back gracefully if unavailable.
        TNEB does not have a fully open API yet — seed CSV is the primary source.
        """
        try:
            resp = self.session.get(
                API_URL,
                params={"api-key": os.environ.get("DATA_GOV_API_KEY", ""), "format": "json"},
                timeout=15,
            )
            resp.raise_for_status()
            records = resp.json().get("records", [])
            return pd.DataFrame(records) if records else None
        except Exception as e:
            logger.info(f"Live API unavailable ({e}), using seed data")
            return None

    def _load_seed_csv(self) -> pd.DataFrame:
        seed_path = os.path.join(
            os.path.dirname(__file__),
            "..", "dbt_project", "seeds", "electricity_sample.csv"
        )
        return pd.read_csv(seed_path)

    def transform(self, df: pd.DataFrame) -> pd.DataFrame:
        df.columns = [c.strip().lower().replace(" ", "_") for c in df.columns]

        # Rename to standard schema
        rename = {
            "district": "district_name",
            "financial_year": "financial_year",
            "year": "financial_year",
            "month": "month",
            "category": "consumer_category",
            "consumer_type": "consumer_category",
            "consumption_mu": "consumption_mu",
            "units_consumed": "consumption_mu",
            "consumers_count": "consumer_count",
            "no_of_consumers": "consumer_count",
        }
        df = df.rename(columns={k: v for k, v in rename.items() if k in df.columns})

        # Normalise district and category
        df["district_name"] = df["district_name"].str.strip().str.title()
        df["consumer_category"] = (
            df["consumer_category"]
            .str.strip().str.lower()
            .map(CONSUMER_CATEGORIES)
            .fillna("Others")
        )

        # Standardise financial year format: "2022-23" or "2022"
        if "financial_year" in df.columns:
            df["financial_year"] = df["financial_year"].astype(str).str[:7]

        # Month normalisation
        df["month"] = df["month"].str.strip().str.title()
        df["month_fy_order"] = df["month"].map(MONTH_ORDER)

        # Numeric
        df["consumption_mu"] = pd.to_numeric(df["consumption_mu"], errors="coerce")
        df["consumer_count"] = pd.to_numeric(
            df.get("consumer_count", pd.Series(dtype=float)), errors="coerce"
        ).astype("Int64")

        df = df.dropna(subset=["district_name", "financial_year", "month", "consumption_mu"])

        return df[[
            "district_name", "financial_year", "month", "month_fy_order",
            "consumer_category", "consumption_mu", "consumer_count",
        ]].reset_index(drop=True)


if __name__ == "__main__":
    loader = ElectricityLoader()
    summary = loader.run()
    print(summary)
