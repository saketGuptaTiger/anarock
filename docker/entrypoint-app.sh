#!/usr/bin/env bash
# Image 1 entrypoint — anarock-app
# Roles: inference | celery | beat | features | consumer
set -euo pipefail

ROLE="${1:-inference}"
shift || true

/app/docker/wait-for-services.sh

case "$ROLE" in
  inference)
    echo "Starting inference worker..."
    exec python -m src.kafka.inference_worker
    ;;
  celery)
    echo "Starting Celery delivery worker..."
    exec celery -A src.scheduling.celery_app worker \
      --loglevel=info \
      --concurrency="${CELERY_CONCURRENCY:-4}" \
      -Q delivery,celery
    ;;
  beat)
    echo "Starting Celery beat..."
    SKIP_KAFKA_WAIT=1 /app/docker/wait-for-services.sh
    exec celery -A src.scheduling.celery_app beat --loglevel=info
    ;;
  features)
    echo "Starting feature recomputation worker..."
    SKIP_KAFKA_WAIT=1 /app/docker/wait-for-services.sh
    exec celery -A src.scheduling.celery_app worker \
      --loglevel=info \
      --concurrency=2 \
      -Q features
    ;;
  consumer)
    echo "Starting decision consumer (Kafka → Celery)..."
    exec python -m src.kafka.decision_consumer
    ;;
  *)
    echo "Unknown role: $ROLE"
    echo "Valid roles: inference, celery, beat, features, consumer"
    exit 1
    ;;
esac
