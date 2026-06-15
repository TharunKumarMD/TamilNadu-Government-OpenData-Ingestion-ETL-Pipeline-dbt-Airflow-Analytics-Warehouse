"""
Base loader class for Tamil Nadu Open Data ingestion.
All dataset-specific loaders inherit from this.
"""

import os
import logging
import hashlib
import json
from abc import ABC, abstractmethod
from datetime import datetime
from typing import Optional

import psycopg2
import psycopg2.extras
import requests
import pandas as pd
from dotenv import load_dotenv

load_dotenv()

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(name)s | %(message)s",
)


class BaseLoader(ABC):
    """
    Abstract base class for all TN Open Data loaders.

    Provides:
    - PostgreSQL connection management
    - Idempotent upsert helper
    - HTTP session with retries
    - Watermark tracking (max loaded_at per table)
    - Run metadata logging
    """

    RAW_SCHEMA = "raw"

    def __init__(self, dataset_name: str):
        self.dataset_name = dataset_name
        self.logger = logging.getLogger(dataset_name)
        self._conn: Optional[psycopg2.extensions.connection] = None
        self._session: Optional[requests.Session] = None
        self.run_id = self._generate_run_id()

    # ------------------------------------------------------------------ #
    # Connection helpers                                                   #
    # ------------------------------------------------------------------ #

    @property
    def conn(self) -> psycopg2.extensions.connection:
        if self._conn is None or self._conn.closed:
            self._conn = psycopg2.connect(
                host=os.environ["POSTGRES_HOST"],
                port=int(os.environ.get("POSTGRES_PORT", 5432)),
                dbname=os.environ["POSTGRES_DB"],
                user=os.environ["POSTGRES_USER"],
                password=os.environ["POSTGRES_PASSWORD"],
            )
        return self._conn

    @property
    def session(self) -> requests.Session:
        if self._session is None:
            self._session = requests.Session()
            adapter = requests.adapters.HTTPAdapter(max_retries=3)
            self._session.mount("https://", adapter)
            self._session.mount("http://", adapter)
            self._session.headers.update(
                {
                    "User-Agent": "TN-DataWarehouse/1.0 (github.com/tn-open-data/tn-data-warehouse)",
                    "api-key": os.environ.get("DATA_GOV_API_KEY", ""),
                }
            )
        return self._session

    def close(self):
        if self._conn and not self._conn.closed:
            self._conn.close()
        if self._session:
            self._session.close()

    # ------------------------------------------------------------------ #
    # Core interface                                                       #
    # ------------------------------------------------------------------ #

    @abstractmethod
    def extract(self) -> pd.DataFrame:
        """Pull raw data from API or file. Return a raw DataFrame."""
        ...

    @abstractmethod
    def transform(self, df: pd.DataFrame) -> pd.DataFrame:
        """Clean, rename, and type-cast columns. Return clean DataFrame."""
        ...

    @abstractmethod
    def get_target_table(self) -> str:
        """Return the raw schema table name (without schema prefix)."""
        ...

    @abstractmethod
    def get_upsert_key(self) -> list[str]:
        """Return list of column names that form the natural key."""
        ...

    def run(self) -> dict:
        """
        Orchestrate extract → transform → load.
        Returns a summary dict with row counts and status.
        """
        self.logger.info(f"Starting run {self.run_id} for {self.dataset_name}")
        start = datetime.utcnow()

        try:
            df_raw = self.extract()
            self.logger.info(f"Extracted {len(df_raw)} rows")

            df_clean = self.transform(df_raw)
            self.logger.info(f"Transformed to {len(df_clean)} rows")

            rows_loaded = self.load(df_clean)
            self.logger.info(f"Loaded {rows_loaded} rows into {self.get_target_table()}")

            status = "success"
            error = None
        except Exception as exc:
            self.logger.exception(f"Run {self.run_id} failed: {exc}")
            status = "failed"
            error = str(exc)
            rows_loaded = 0
        finally:
            self.close()

        elapsed = (datetime.utcnow() - start).total_seconds()
        summary = {
            "run_id": self.run_id,
            "dataset": self.dataset_name,
            "status": status,
            "rows_loaded": rows_loaded,
            "elapsed_seconds": round(elapsed, 2),
            "error": error,
        }
        self.logger.info(f"Run complete: {json.dumps(summary)}")
        return summary

    # ------------------------------------------------------------------ #
    # Load helper                                                          #
    # ------------------------------------------------------------------ #

    def load(self, df: pd.DataFrame) -> int:
        """
        Upsert DataFrame rows into raw schema table.
        Uses ON CONFLICT DO UPDATE so re-runs are idempotent.
        Returns number of rows inserted/updated.
        """
        if df.empty:
            self.logger.warning("Empty DataFrame — nothing to load")
            return 0

        df = df.copy()
        df["_loaded_at"] = datetime.utcnow()
        df["_run_id"] = self.run_id

        table = f"{self.RAW_SCHEMA}.{self.get_target_table()}"
        cols = list(df.columns)
        upsert_keys = self.get_upsert_key()

        placeholders = ", ".join(["%s"] * len(cols))
        col_names = ", ".join(cols)
        update_clause = ", ".join(
            f"{c} = EXCLUDED.{c}" for c in cols if c not in upsert_keys
        )
        conflict_cols = ", ".join(upsert_keys)

        sql = f"""
            INSERT INTO {table} ({col_names})
            VALUES ({placeholders})
            ON CONFLICT ({conflict_cols})
            DO UPDATE SET {update_clause}
        """

        rows = [tuple(row) for row in df.itertuples(index=False, name=None)]

        with self.conn as conn:
            with conn.cursor() as cur:
                psycopg2.extras.execute_batch(cur, sql, rows, page_size=500)

        return len(rows)

    # ------------------------------------------------------------------ #
    # Watermark helper                                                     #
    # ------------------------------------------------------------------ #

    def get_watermark(self, table: str, date_col: str) -> Optional[str]:
        """Return the max date already loaded for this table."""
        sql = f"SELECT MAX({date_col}) FROM {self.RAW_SCHEMA}.{table}"
        try:
            with self.conn.cursor() as cur:
                cur.execute(sql)
                result = cur.fetchone()
                return str(result[0]) if result and result[0] else None
        except psycopg2.errors.UndefinedTable:
            return None

    # ------------------------------------------------------------------ #
    # Utility                                                              #
    # ------------------------------------------------------------------ #

    @staticmethod
    def _generate_run_id() -> str:
        ts = datetime.utcnow().isoformat()
        return hashlib.md5(ts.encode()).hexdigest()[:8]
