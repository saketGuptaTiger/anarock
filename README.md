# Anarock Nudge System

Personalised booking nudges for community facilities — propensity scoring, optimal send-time, and content ranking at ~19k nudges/day.

**Repository:** https://github.com/saketGuptaTiger/anarock

## Architecture

```
┌─────────────┐    hourly     ┌──────────────┐
│  PostgreSQL │──────────────▶│    Redis     │
│  bookings   │  feature job  │ user:{id}:   │
└─────────────┘               │   features   │
       │                        └──────┬───────┘
       │ daily 6 AM                    │ HGETALL
       ▼                               ▼
┌─────────────┐   user batches  ┌──────────────┐
│   Celery    │────────────────▶│    Kafka     │
│   Beat      │                 │ user_batches │
└─────────────┘                 └──────┬───────┘
                                         │
                    ┌────────────────────┼────────────────────┐
                    ▼                    ▼                    ▼
             ┌────────────┐       ┌────────────┐       ┌────────────┐
             │ Inference  │       │ Inference  │       │ Inference  │
             │  Worker 1  │       │  Worker 2  │  ...  │  Worker N  │
             └─────┬──────┘       └─────┬──────┘       └─────┬──────┘
                   │  propensity + send-time + ranker        │
                   └────────────────────┬────────────────────┘
                                        ▼
                                 ┌──────────────┐
                                 │    Kafka     │
                                 │  decisions   │
                                 └──────┬───────┘
                                        ▼
                                 ┌──────────────┐
                                 │    Celery    │  ETA = send_at
                                 │   Delivery   │
                                 └──────┬───────┘
                                        ▼
                                 ┌──────────────┐
                                 │  nudge_log   │──▶ Kafka ──▶ Flink ──▶ S3 Parquet
                                 └──────────────┘
```

## Daily Volume

| Stage | Rate | Count |
|-------|------|-------|
| Total users | — | 100,000 |
| Opted in | × 0.60 | 60,000 |
| Propensity ≥ 0.35 | × 0.40 | 24,000 |
| Frequency cap pass | × 0.80 | **~19,200** |

Realistic band: **15,000 – 25,000**/day (weekends +30–40%).

## Quick Start

### Option A — Full stack in Docker (recommended)

Two images contain the **entire application** (all code, ML models, scripts, schema):

| Image | Purpose |
|-------|---------|
| `anarock-app` | Long-running workers: inference, Celery, beat, feature worker, decision consumer |
| `anarock-runner` | One-shot jobs: migrate, seed, features, smoke test, pipeline |

```bash
bash scripts/docker-up.sh
```

Or manually:

```bash
docker compose build
docker compose up -d
docker compose --profile test run --rm smoke-test   # end-to-end validation
```

One-off runner commands:

```bash
docker compose run --rm setup seed       # seed data
docker compose run --rm setup smoke      # full smoke test
docker compose run --rm setup pipeline   # publish to Kafka
docker compose run --rm setup features   # recompute Redis features
```

Scale inference workers:

```bash
docker compose up -d --scale inference-worker=3
```

### Option B — Local Python dev

**Prerequisite:** [Docker Desktop](https://www.docker.com/products/docker-desktop/) must be running.

Run everything in one shot:

```bash
bash scripts/setup.sh
```

Or step by step (run each line separately — do not paste comment lines):

```bash
docker compose up -d postgres redis

python3 -m venv .venv
.venv/bin/pip install -r requirements.txt

PYTHONPATH=. .venv/bin/python scripts/check_services.py
PYTHONPATH=. .venv/bin/python scripts/seed_data.py
PYTHONPATH=. .venv/bin/python scripts/run_daily_pipeline.py --estimate-only
```

## Troubleshooting

**`Connection refused` on port 5432**

PostgreSQL is not running. Fix:

```bash
open -a Docker          # start Docker Desktop (macOS)
docker compose up -d postgres redis
python scripts/check_services.py
```

**`zsh: command not found: #`**

You pasted a comment line from the README. Only run the actual commands (lines without `#`).

**Schema not applied**

The schema is auto-loaded when Postgres starts for the first time. To apply manually:

```bash
psql postgresql://anarock:anarock@localhost:5432/anarock -f schema/001_initial.sql
```

## Sample Nudge Output

```json
{
  "user_id": "u_8823",
  "send_at": "2025-06-14T08:15:00+05:30",
  "channel": "push",
  "title": "Badminton court available!",
  "body": "Court B is open 9–10 AM tomorrow — your usual slot.",
  "deep_link": "/book/facility/badminton-B/slot/2025-06-15T09:00",
  "model_scores": {
    "propensity": 0.71,
    "send_time_window": "08:00–08:30",
    "rank_position": 1
  }
}
```

## ML Models

| Model | Algorithm | Trains on | Output |
|-------|-----------|-----------|--------|
| Propensity | LightGBM | 1M bookings | p(book) per (user, facility, slot) |
| Send-time | Empirical histogram | nudge_log opens | Best 30-min window per user |
| Content ranker | ALS matrix factorisation | Booking co-occurrence | Top-3 (facility, slot) pairs |

All three are **stateless inference workers** — containerised, auto-scaled via Kubernetes HPA. Scale pods = linear throughput. No shared mutable state.

## Project Structure

```
schema/           PostgreSQL DDL (users, bookings, facilities, nudge_log)
config/           Settings (thresholds, Kafka topics, Redis)
src/
  features/       Hourly Redis feature recomputation
  models/         Propensity (LightGBM), send-time, content ranker (ALS)
  engine/         Decision engine + frequency capping
  kafka/          Producer + inference worker consumer
  scheduling/     Celery tasks (delivery, daily pipeline, feature jobs)
scripts/          Seed data, run pipeline
k8s/              HPA + deployment manifests
docker/           Container images
```

## Scaling

- **Kafka**: partitioned by `user_id % N` — each partition owned by one worker replica
- **Redis**: `HGETALL` feature reads — O(1), no cross-shard joins
- **ONNX Runtime**: CPU-only inference, cheap to replicate
- **Celery**: independent delivery scaling from scoring workers
- **nudge_log**: hot path writes to Kafka → Flink → Parquet on S3

```bash
# Scale inference workers locally
docker compose up --scale inference-worker=4

# Kubernetes HPA
kubectl apply -f k8s/inference-worker.yaml
```

## Configuration

Key thresholds in `config/settings.py`:

| Setting | Default | Description |
|---------|---------|-------------|
| `propensity_threshold` | 0.35 | Min score to send nudge |
| `frequency_cap_hours` | 48 | Cap window per user |
| `max_nudges_per_cap_window` | 1 | Max nudges in cap window |
| `send_time_epsilon` | 0.10 | ε-greedy exploration for new users |

Environment variables override defaults (see `.env.example`).
