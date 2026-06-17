#!/usr/bin/env bash
set -euo pipefail

cd "$(dirname "$0")/.."

echo "==> Anarock setup"

if ! docker info >/dev/null 2>&1; then
  echo ""
  echo "ERROR: Docker is not running."
  echo "  1. Open Docker Desktop"
  echo "  2. Wait until it shows 'Running'"
  echo "  3. Run this script again:  bash scripts/setup.sh"
  exit 1
fi

echo "==> Starting Postgres + Redis + Kafka..."
docker compose up -d postgres redis zookeeper kafka

echo "==> Waiting for Postgres..."
for i in {1..30}; do
  if docker compose exec -T postgres pg_isready -U anarock >/dev/null 2>&1; then
    echo "    Postgres is ready."
    break
  fi
  if [ "$i" -eq 30 ]; then
    echo "ERROR: Postgres did not become ready in time."
    exit 1
  fi
  sleep 1
done

if [ ! -d .venv ]; then
  echo "==> Creating Python venv..."
  python3 -m venv .venv
fi

echo "==> Installing Python dependencies..."
.venv/bin/pip install -q -r requirements.txt

echo "==> Applying schema migrations..."
docker compose exec -T postgres psql -U anarock -d anarock -f - < schema/002_partitions_2026.sql

echo "==> Seeding demo data..."
PYTHONPATH=. .venv/bin/python scripts/seed_data.py

echo "==> Computing Redis features..."
PYTHONPATH=. .venv/bin/python -c "from src.features.user_features import compute_and_store_features; print(compute_and_store_features(), 'users updated')"

echo ""
echo "Setup complete. Try:"
echo "  PYTHONPATH=. .venv/bin/python scripts/run_daily_pipeline.py --estimate-only"
