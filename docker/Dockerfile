# Shared base — both anarock-app and anarock-runner images contain the full codebase.
FROM python:3.11-slim AS anarock-base

WORKDIR /app

RUN apt-get update && apt-get install -y --no-install-recommends \
    libgomp1 \
    postgresql-client \
    && rm -rf /var/lib/apt/lists/*

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY . .

ENV PYTHONPATH=/app \
    PYTHONUNBUFFERED=1 \
    OPENBLAS_NUM_THREADS=1 \
    OMP_NUM_THREADS=1

RUN chmod +x docker/entrypoint-app.sh docker/entrypoint-runner.sh

# ─── Image 1: long-running workers (inference, celery, consumers) ─────────────
FROM anarock-base AS anarock-app

EXPOSE 8080

ENTRYPOINT ["/app/docker/entrypoint-app.sh"]
CMD ["inference"]

# ─── Image 2: one-shot jobs (setup, seed, migrate, smoke test) ───────────────
FROM anarock-base AS anarock-runner

ENTRYPOINT ["/app/docker/entrypoint-runner.sh"]
CMD ["setup"]
