#!/usr/bin/env bash
# setup.sh — one-shot dev environment setup
set -euo pipefail

echo "🏛️  TN Data Warehouse — Setup"
echo "================================"

# Check prerequisites
command -v docker >/dev/null 2>&1 || { echo "❌ Docker not found. Install Docker Desktop first."; exit 1; }
command -v python3 >/dev/null 2>&1 || { echo "❌ Python 3 not found."; exit 1; }

# Copy env file if not exists
if [ ! -f .env ]; then
  cp .env.example .env
  echo "✅ Created .env from .env.example — edit DATA_GOV_API_KEY if needed"
fi

# Start containers
echo ""
echo "🐳 Starting Docker services..."
docker-compose up -d

echo ""
echo "⏳ Waiting for PostgreSQL to be ready..."
until docker-compose exec -T postgres pg_isready -U tn_user 2>/dev/null; do
  sleep 2
done
echo "✅ PostgreSQL ready"

# Install Python deps
echo ""
echo "🐍 Installing Python dependencies..."
pip install -r requirements.txt --quiet

# Install dbt deps
echo ""
echo "📦 Installing dbt packages..."
cd dbt_project
dbt deps --profiles-dir .
cd ..

echo ""
echo "🌱 Loading seed data..."
cd dbt_project
dbt seed --profiles-dir . --select dim_district_seed rainfall_sample crop_yield_sample electricity_sample
cd ..

echo ""
echo "🔄 Running dbt models..."
cd dbt_project
dbt run --profiles-dir .
cd ..

echo ""
echo "✅ Running dbt tests..."
cd dbt_project
dbt test --profiles-dir . || echo "⚠️  Some tests failed — check output above"
cd ..

echo ""
echo "🎉 Setup complete!"
echo ""
echo "  Airflow UI:  http://localhost:8080  (admin / admin)"
echo "  Metabase:    http://localhost:3000"
echo "  PostgreSQL:  localhost:5432  DB=tn_warehouse"
echo ""
echo "  Next: trigger DAGs in Airflow, then refresh Metabase dashboards."
