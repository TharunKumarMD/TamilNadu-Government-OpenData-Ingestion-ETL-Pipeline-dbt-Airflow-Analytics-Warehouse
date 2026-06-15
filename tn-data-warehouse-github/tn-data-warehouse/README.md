# 🏛️ Tamil Nadu Government Open Data Warehouse

A production-grade data warehouse built on Tamil Nadu's public datasets from [data.gov.in](https://data.gov.in) and [tn.gov.in](https://tn.gov.in). Ingests rainfall, crop yield, electricity consumption, and population data — models them as a star schema using dbt — and exposes district-level dashboards via Metabase.

---

## 📐 Architecture

```
data.gov.in API / CSV files
        │
        ▼
┌─────────────────────┐
│  Airflow DAGs       │  ← scheduled incremental loads
│  (Python loaders)   │
└────────┬────────────┘
         │ raw CSV → PostgreSQL (raw layer)
         ▼
┌─────────────────────┐
│  dbt Project        │
│  raw → staging      │  ← clean, type-cast, rename
│  staging → marts    │  ← star schema, metrics, tests
└────────┬────────────┘
         │
         ▼
┌─────────────────────┐
│  PostgreSQL          │  ← tn_warehouse DB
│  (Analytics Layer)  │
└────────┬────────────┘
         │
         ▼
┌─────────────────────┐
│  Metabase           │  ← district dashboards
└─────────────────────┘
```

---

## 📦 Datasets Used

| Dataset | Source | Granularity | Update Freq |
|---|---|---|---|
| District Rainfall | data.gov.in | District / Month | Annual |
| Crop Production | data.gov.in | District / Season / Crop | Annual |
| TNEB Electricity Consumption | tn.gov.in | District / Month | Monthly |
| District Population | Census 2011 | District | Static |

---

## 🛠️ Tech Stack

| Layer | Tool |
|---|---|
| Orchestration | Apache Airflow 2.8 |
| Transformation | dbt-core 1.7 + dbt-postgres |
| Storage | PostgreSQL 15 |
| Dashboards | Metabase |
| Containerisation | Docker + Docker Compose |
| Language | Python 3.11 |
| Testing | dbt tests + Great Expectations |

---

## 🚀 Quick Start

### Prerequisites
- Docker & Docker Compose
- Python 3.11+
- Make (optional but recommended)

### 1. Clone and configure

```bash
git clone https://github.com/tn-open-data/tn-data-warehouse.git
cd tn-data-warehouse
cp .env.example .env
# Edit .env with your settings
```

### 2. Start all services

```bash
docker-compose up -d
```

This starts:
- PostgreSQL on `localhost:5432`
- Airflow webserver on `localhost:8080`
- Metabase on `localhost:3000`

### 3. Initialise Airflow

```bash
docker-compose exec airflow airflow db init
docker-compose exec airflow airflow users create \
  --username admin --password admin \
  --firstname Admin --lastname User \
  --role Admin --email admin@example.com
```

### 4. Run ingestion DAGs

Visit [localhost:8080](http://localhost:8080), enable and trigger:
- `tn_rainfall_ingestion`
- `tn_crop_yield_ingestion`
- `tn_electricity_ingestion`

### 5. Run dbt transformations

```bash
cd dbt_project
pip install dbt-postgres
dbt deps
dbt run
dbt test
dbt docs generate && dbt docs serve
```

### 6. Open Metabase dashboard

Visit [localhost:3000](http://localhost:3000), connect to PostgreSQL, and import `dashboard/tn_dashboard.json`.

---

## 🗂️ Project Structure

```
tn-data-warehouse/
├── airflow/
│   ├── dags/
│   │   ├── tn_rainfall_dag.py
│   │   ├── tn_crop_yield_dag.py
│   │   └── tn_electricity_dag.py
│   └── plugins/
│       └── tn_hooks.py
├── ingestion/
│   ├── rainfall_loader.py
│   ├── crop_yield_loader.py
│   ├── electricity_loader.py
│   └── base_loader.py
├── dbt_project/
│   ├── models/
│   │   ├── raw/          ← source declarations
│   │   ├── staging/      ← stg_* models (clean)
│   │   └── marts/        ← fact_* and dim_* tables
│   ├── tests/            ← custom generic tests
│   ├── macros/           ← reusable SQL macros
│   └── seeds/            ← static reference data
├── dashboard/
│   └── tn_dashboard.json
├── scripts/
│   ├── setup.sh
│   └── reset_db.sh
├── docker-compose.yml
├── .env.example
└── README.md
```

---

## 📊 dbt Data Model

```
dim_district          dim_date          dim_crop
     │                    │                 │
     └──────────┬─────────┘                 │
                ▼                           │
        fact_rainfall           fact_crop_yield
        fact_electricity              │
                │                    │
                └────────────────────┘
                         │
                   mart_district_summary
                   (district health score)
```

### Key Metrics (mart layer)

- `avg_rainfall_mm` — 5-year rolling average rainfall per district
- `crop_yield_kg_per_hectare` — normalised yield by crop and season
- `electricity_kwh_per_capita` — monthly per-capita consumption
- `district_agri_stress_score` — composite: rainfall deficit × yield drop

---

## ✅ dbt Test Coverage

- **Not null** on all primary keys and foreign keys
- **Unique** on surrogate keys
- **Accepted values** on season, crop_type, district codes
- **Referential integrity** across all fact → dim joins
- **Custom test**: `test_no_future_dates.sql` — no dates beyond today
- **Custom test**: `test_rainfall_range.sql` — rainfall between 0 and 3000mm

---

## 🔄 Incremental Loading Strategy

All DAGs use **idempotent incremental loads**:

```python
# Each loader checks max(loaded_at) before fetching
# Re-running a DAG never duplicates records
# PostgreSQL ON CONFLICT DO UPDATE for upserts
```

---

## 📈 Sample Insights

- Districts with below-average rainfall show 23% lower paddy yield in the same season
- Top 3 electricity-consuming districts: Chennai, Coimbatore, Madurai
- Erode and Salem show highest crop yield despite moderate rainfall (irrigation efficiency)

---

## 🤝 Data Sources & Credits

- [data.gov.in](https://data.gov.in) — India's Open Government Data Platform
- [Tamil Nadu e-Governance Agency](https://tnega.tn.gov.in)
- Census of India 2011

All data is publicly available under the [NDSAP Open Data License](https://data.gov.in/sites/default/files/Gazette_Notification_NDSAP.pdf).

---

## 📄 License

MIT License — see [LICENSE](LICENSE)
