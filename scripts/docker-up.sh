#!/usr/bin/env bash
# Build both images and start the full stack.
set -euo pipefail
cd "$(dirname "$0")/.."

echo "==> Building anarock-app and anarock-runner images..."
docker compose build

echo "==> Starting full stack..."
docker compose up -d

echo ""
echo "Images:"
docker images anarock-app anarock-runner --format "  {{.Repository}}:{{.Tag}}  ({{.Size}})"
echo ""
echo "Services:"
docker compose ps --format "  {{.Service}}  {{.Status}}"
echo ""
echo "Run one-off jobs (anarock-runner):"
echo "  docker compose run --rm setup seed"
echo "  docker compose run --rm setup smoke"
echo "  docker compose run --rm setup pipeline"
echo "  docker compose --profile test run --rm smoke-test"
