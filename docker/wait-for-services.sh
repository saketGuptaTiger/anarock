#!/usr/bin/env bash
# Wait for Postgres, Redis, and Kafka before starting app/runner commands.
set -euo pipefail

POSTGRES_HOST="${POSTGRES_HOST:-postgres}"
POSTGRES_PORT="${POSTGRES_PORT:-5432}"
REDIS_HOST="${REDIS_HOST:-redis}"
REDIS_PORT="${REDIS_PORT:-6379}"
KAFKA_HOST="${KAFKA_HOST:-kafka}"
KAFKA_PORT="${KAFKA_PORT:-9092}"
MAX_WAIT="${MAX_WAIT:-90}"

wait_for() {
  local name="$1" host="$2" port="$3"
  local elapsed=0
  echo "Waiting for ${name} at ${host}:${port}..."
  while ! python -c "
import socket, sys
s = socket.socket()
s.settimeout(1)
try:
    s.connect(('${host}', ${port}))
    sys.exit(0)
except OSError:
    sys.exit(1)
finally:
    s.close()
" 2>/dev/null; do
    elapsed=$((elapsed + 1))
    if [ "$elapsed" -ge "$MAX_WAIT" ]; then
      echo "ERROR: ${name} not ready after ${MAX_WAIT}s"
      exit 1
    fi
    sleep 1
  done
  echo "  ${name} is ready."
}

wait_for "PostgreSQL" "$POSTGRES_HOST" "$POSTGRES_PORT"
wait_for "Redis" "$REDIS_HOST" "$REDIS_PORT"

# Kafka is optional for feature-only celery beat
if [ "${SKIP_KAFKA_WAIT:-0}" != "1" ]; then
  wait_for "Kafka" "$KAFKA_HOST" "$KAFKA_PORT"
fi
