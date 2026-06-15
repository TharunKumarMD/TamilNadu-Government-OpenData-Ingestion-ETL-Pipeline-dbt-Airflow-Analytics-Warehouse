"""
Crop yield ingestion loader.

Source: data.gov.in — Crop Production Statistics, Tamil Nadu
API Resource ID: 35be999b-0208-4354-b557-f016d209a811

Loads district-level crop production data:
- Crop name, season (Kharif / Rabi / Zaid / Annual)
- Area (hectares), production (tonnes), yield (kg/hectare)
"""

import os
import logging
from typing import Optional

import pandas as pd
import requests

from base_loader import BaseLoader

logger = logging.getLogger("crop_yield_loader")

RESOURCE_ID = "35be999b-0208-4354-b557-f016d209a811"
API_BASE = "https://api.data.gov.in/resource"

VALID_SEASONS = {"kharif", "rabi", "zaid", "annual", "whole year", "summer"}

CROP_CATEGORY_MAP = {
    "rice": "cereals", "wheat": "cereals", "maize": "cereals",
    "groundnut": "oilseeds", "sunflower": "oilseeds", "gingelly": "oilseeds",
    "cotton": "commercial", "sugarcane": "commercial", "banana": "fruits",
    "tomato": "vegetables", "onion": "vegetables", "potato": "vegetables",
    "coconut": "plantation", "arecanut": "plantation",
    "blackgram": "pulses", "greengram": "pulses", "redgram": "pulses",
}


class CropYieldLoader(BaseLoader):

    def __init__(self):
        super().__init__("tn_crop_yield")

    def get_target_table(self) -> str:
        return "crop_yield_raw"

    def get_upsert_key(self) -> list[str]:
        return ["district_name", "crop_year", "season", "crop_name"]

    def extract(self) -> pd.DataFrame:
        df = self._fetch_from_api()
        if df is None or df.empty:
            logger.warning("API unavailable — using seed CSV")
            df = self._load_seed_csv()
        return df

    def _fetch_from_api(self) -> Optional[pd.DataFrame]:
        try:
            all_records = []
            offset = 0
            limit = 1000

            while True:
                params = {
                    "api-key": os.environ.get("DATA_GOV_API_KEY", ""),
                    "format": "json",
                    "limit": limit,
                    "offset": offset,
                    "filters[State_Name]": "Tamil Nadu",
                }
                resp = self.session.get(
                    f"{API_BASE}/{RESOURCE_ID}", params=params, timeout=30
                )
                resp.raise_for_status()
                data = resp.json()
                records = data.get("records", [])

                if not records:
                    break

                all_records.extend(records)
                offset += limit

                if offset >= data.get("total", 0):
                    break

            return pd.DataFrame(all_records) if all_records else None

        except (requests.RequestException, KeyError, ValueError) as e:
            logger.warning(f"API error: {e}")
            return None

    def _load_seed_csv(self) -> pd.DataFrame:
        seed_path = os.path.join(
            os.path.dirname(__file__),
            "..", "dbt_project", "seeds", "crop_yield_sample.csv"
        )
        return pd.read_csv(seed_path)

    def transform(self, df: pd.DataFrame) -> pd.DataFrame:
        df.columns = [c.strip().lower().replace(" ", "_") for c in df.columns]

        rename_map = {
            "state_name": "state_name",
            "district_name": "district_name",
            "crop_year": "crop_year",
            "season": "season",
            "crop": "crop_name",
            "area": "area_hectares",
            "production": "production_tonnes",
        }
        df = df.rename(columns={k: v for k, v in rename_map.items() if k in df.columns})

        # Normalise text fields
        for col in ["district_name", "season", "crop_name"]:
            if col in df.columns:
                df[col] = df[col].str.strip().str.title()

        # Filter valid seasons
        df["season_clean"] = df["season"].str.lower().str.strip()
        df = df[df["season_clean"].isin(VALID_SEASONS)].copy()
        df["season"] = df["season_clean"].str.title()

        # Numeric conversion
        df["crop_year"] = pd.to_numeric(
            df["crop_year"].astype(str).str[:4], errors="coerce"
        ).astype("Int64")
        df["area_hectares"] = pd.to_numeric(df["area_hectares"], errors="coerce")
        df["production_tonnes"] = pd.to_numeric(df["production_tonnes"], errors="coerce")

        # Derived: yield per hectare
        df["yield_kg_per_hectare"] = (
            (df["production_tonnes"] * 1000) / df["area_hectares"]
        ).where(df["area_hectares"] > 0)
        df["yield_kg_per_hectare"] = df["yield_kg_per_hectare"].clip(upper=100_000)

        # Crop category
        df["crop_category"] = (
            df["crop_name"].str.lower().map(CROP_CATEGORY_MAP).fillna("other")
        )

        df = df.dropna(subset=["district_name", "crop_year", "season", "crop_name"])

        return df[[
            "district_name", "crop_year", "season", "crop_name",
            "crop_category", "area_hectares", "production_tonnes",
            "yield_kg_per_hectare",
        ]].reset_index(drop=True)


if __name__ == "__main__":
    loader = CropYieldLoader()
    summary = loader.run()
    print(summary)
