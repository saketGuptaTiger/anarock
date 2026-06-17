#!/usr/bin/env python3
"""
End-to-end smoke test using in-process dummy workers.

Replaces separate inference-worker + Celery processes for local validation:
  Postgres → Kafka (user batches) → dummy inference → Kafka (decisions)
  → dummy delivery → nudge_log

Usage:
  python scripts/smoke_test.py              # full pipeline
  python scripts/smoke_test.py --ml-only    # ML engine only (no Kafka)
"""

from __future__ import annotations

import argparse
import json
import logging
import os
import sys

os.environ.setdefault("OPENBLAS_NUM_THREADS", "1")
os.environ.setdefault("OMP_NUM_THREADS", "1")

from src.db import db_cursor
from src.local.dummy_workers import (
    run_dummy_celery_delivery,
    run_dummy_inference_worker,
    run_ml_only,
)
from src.scheduling.tasks import run_daily_nudge_pipeline

logging.basicConfig(level=logging.INFO, format="%(levelname)s %(message)s")
logger = logging.getLogger(__name__)


def _count_nudge_log() -> int:
    with db_cursor() as cur:
        cur.execute("SELECT COUNT(*) AS n FROM nudge_log")
        return int(cur.fetchone()["n"])


def main() -> int:
    parser = argparse.ArgumentParser(description="Anarock end-to-end smoke test")
    parser.add_argument("--ml-only", action="store_true", help="Test ML engine only")
    parser.add_argument("--user-limit", type=int, default=5, help="Users for --ml-only")
    args = parser.parse_args()

    print("\n=== Anarock Smoke Test ===\n")

    if args.ml_only:
        print("[1/1] ML decision engine (no Kafka)...")
        result = run_ml_only(user_limit=args.user_limit)
        print(json.dumps(result, indent=2, default=str))
        print(f"\n✓ Generated {result['nudges_generated']} nudges for {result['users_tested']} users")
        print("\nNote: LightGBM warning is OK — heuristic scoring is used when libomp is missing.")
        return 0

    before = _count_nudge_log()

    print("[1/4] Publishing user batches to Kafka...")
    publish_result = run_daily_nudge_pipeline()
    print(f"      {publish_result['batches_published']} batches, {publish_result['total_users']} users")

    print("[2/4] Dummy inference worker (propensity + send-time + ranker)...")
    inference_result = run_dummy_inference_worker()
    print(f"      {inference_result['decisions_emitted']} decisions from {inference_result['users_scored']} users")

    print("[3/4] Dummy Celery delivery (push + nudge_log)...")
    delivery_result = run_dummy_celery_delivery()
    print(f"      {delivery_result['delivered']} delivered, {delivery_result['failed']} failed")

    after = _count_nudge_log()
    print(f"[4/4] nudge_log: {before} → {after} rows (+{after - before})")

    print("\n=== Summary ===")
    summary = {
        "kafka_batches": publish_result["batches_published"],
        "users_scored": inference_result["users_scored"],
        "decisions_emitted": inference_result["decisions_emitted"],
        "nudges_delivered": delivery_result["delivered"],
        "nudge_log_rows_added": after - before,
    }
    print(json.dumps(summary, indent=2))

    if delivery_result["delivered"] > 0 and after > before:
        print("\n✓ Full pipeline works end-to-end.")
        return 0

    print("\n✗ Pipeline incomplete — check Kafka is running: docker compose up -d kafka", file=sys.stderr)
    return 1


if __name__ == "__main__":
    sys.exit(main())
