#!/usr/bin/env bash
# Image 2 entrypoint — anarock-runner
# Commands: setup | migrate | seed | features | smoke | pipeline | shell
set -euo pipefail

CMD="${1:-setup}"
shift || true

/app/docker/wait-for-services.sh

case "$CMD" in
  setup)
    echo "==> migrate"
    psql "${POSTGRES_DSN:-postgresql://anarock:anarock@postgres:5432/anarock}" \
      -f schema/002_partitions_2026.sql
    echo "==> seed (skip if users exist)"
    USER_COUNT="$(psql "${POSTGRES_DSN:-postgresql://anarock:anarock@postgres:5432/anarock}" -tAc 'SELECT COUNT(*) FROM users')"
    if [ "${USER_COUNT// /}" = "0" ]; then
      python scripts/seed_data.py
    else
      echo "Skipping seed — ${USER_COUNT} users already exist"
    fi
    echo "==> features"
    python -c "from src.features.user_features import compute_and_store_features; print(compute_and_store_features(), 'users updated')"
    echo "==> setup complete"
    ;;
  migrate)
    psql "${POSTGRES_DSN:-postgresql://anarock:anarock@postgres:5432/anarock}" \
      -f schema/002_partitions_2026.sql
    ;;
  seed)
    python scripts/seed_data.py
    ;;
  features)
    python -c "from src.features.user_features import compute_and_store_features; print(compute_and_store_features(), 'users updated')"
    ;;
  smoke)
    python scripts/smoke_test.py "$@"
    ;;
  pipeline)
    python scripts/run_daily_pipeline.py --run
    ;;
  shell)
    exec bash
    ;;
  *)
    echo "Unknown command: $CMD"
    echo "Valid: setup, migrate, seed, features, smoke, pipeline, shell"
    exit 1
    ;;
esac
