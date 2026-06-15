"""
Unit tests for ingestion loaders.
Run with: pytest tests/ -v
"""

import sys
import os
import pytest
import pandas as pd

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "ingestion"))


class TestRainfallLoader:

    def test_transform_wide_to_long(self):
        """Should melt wide month columns to long format."""
        from rainfall_loader import RainfallLoader
        loader = RainfallLoader.__new__(RainfallLoader)
        loader.dataset_name = "test"

        raw = pd.DataFrame({
            "district_name": ["Chennai", "Coimbatore"],
            "year": [2021, 2021],
            "jan": [12.3, 4.5],
            "feb": [8.1, 2.3],
            "mar": [14.5, 11.2],
        })

        result = loader.transform(raw)

        assert len(result) == 6  # 2 districts × 3 months
        assert set(result.columns) >= {"district_name", "year", "month", "rainfall_mm"}
        assert result["rainfall_mm"].notna().all()

    def test_transform_clips_negative_rainfall(self):
        """Negative rainfall values should be filtered out."""
        from rainfall_loader import RainfallLoader
        loader = RainfallLoader.__new__(RainfallLoader)
        loader.dataset_name = "test"

        raw = pd.DataFrame({
            "district_name": ["Chennai"],
            "year": [2021],
            "jan": [-10.0],  # invalid
        })

        result = loader.transform(raw)
        assert len(result) == 0  # negative clipped, then filtered

    def test_transform_unknown_district_excluded(self):
        """Districts not in TN_DISTRICTS should be excluded."""
        from rainfall_loader import RainfallLoader
        loader = RainfallLoader.__new__(RainfallLoader)
        loader.dataset_name = "test"

        raw = pd.DataFrame({
            "district_name": ["Chennai", "Mumbai"],  # Mumbai not in TN
            "year": [2021, 2021],
            "jan": [12.3, 5.6],
        })

        result = loader.transform(raw)
        assert "Mumbai" not in result["district_name"].values
        assert "Chennai" in result["district_name"].values


class TestCropYieldLoader:

    def test_transform_derives_yield(self):
        """yield_kg_per_hectare should be computed from area and production."""
        from crop_yield_loader import CropYieldLoader
        loader = CropYieldLoader.__new__(CropYieldLoader)
        loader.dataset_name = "test"

        raw = pd.DataFrame({
            "district_name": ["Thanjavur"],
            "crop_year": [2021],
            "season": ["Kharif"],
            "crop": ["Rice"],
            "area": [1000.0],        # hectares
            "production": [5.0],     # tonnes → 5000 kg → 5 kg/ha
        })

        result = loader.transform(raw)
        assert len(result) == 1
        assert result["yield_kg_per_hectare"].iloc[0] == pytest.approx(5.0, rel=0.01)

    def test_transform_invalid_season_excluded(self):
        """Records with unrecognised seasons should be dropped."""
        from crop_yield_loader import CropYieldLoader
        loader = CropYieldLoader.__new__(CropYieldLoader)
        loader.dataset_name = "test"

        raw = pd.DataFrame({
            "district_name": ["Madurai"],
            "crop_year": [2021],
            "season": ["Unknown Season"],
            "crop": ["Maize"],
            "area": [500.0],
            "production": [2.0],
        })

        result = loader.transform(raw)
        assert len(result) == 0

    def test_transform_crop_category_mapping(self):
        """Crop category should be correctly inferred from crop name."""
        from crop_yield_loader import CropYieldLoader
        loader = CropYieldLoader.__new__(CropYieldLoader)
        loader.dataset_name = "test"

        raw = pd.DataFrame({
            "district_name": ["Erode", "Coimbatore"],
            "crop_year": [2021, 2021],
            "season": ["Annual", "Kharif"],
            "crop": ["Sugarcane", "Rice"],
            "area": [1000.0, 500.0],
            "production": [80.0, 2.0],
        })

        result = loader.transform(raw)
        cats = dict(zip(result["crop_name"], result["crop_category"]))
        assert cats.get("Sugarcane") == "commercial"
        assert cats.get("Rice") == "cereals"


class TestElectricityLoader:

    def test_transform_normalises_consumer_category(self):
        """Various spellings of category should map to standard values."""
        from electricity_loader import ElectricityLoader
        loader = ElectricityLoader.__new__(ElectricityLoader)
        loader.dataset_name = "test"

        raw = pd.DataFrame({
            "district": ["Chennai", "Coimbatore"],
            "financial_year": ["2022-23", "2022-23"],
            "month": ["April", "April"],
            "month_fy_order": [1, 1],
            "category": ["hut", "agricultural"],  # non-standard
            "consumption_mu": [12.3, 45.6],
        })

        result = loader.transform(raw)
        assert "Domestic" in result["consumer_category"].values
        assert "Agricultural" in result["consumer_category"].values

    def test_transform_excludes_zero_consumption(self):
        """Zero consumption rows should be filtered."""
        from electricity_loader import ElectricityLoader
        loader = ElectricityLoader.__new__(ElectricityLoader)
        loader.dataset_name = "test"

        raw = pd.DataFrame({
            "district": ["Chennai"],
            "financial_year": ["2022-23"],
            "month": ["April"],
            "month_fy_order": [1],
            "category": ["Domestic"],
            "consumption_mu": [0.0],
        })

        result = loader.transform(raw)
        assert len(result) == 0
