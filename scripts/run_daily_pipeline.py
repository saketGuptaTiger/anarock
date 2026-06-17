#!/usr/bin/env python3
"""Run the daily nudge pipeline and print volume estimate."""

from __future__ import annotations

import argparse
import json

from src.engine.decision_engine import DecisionEngine
from src.features.user_features import compute_and_store_features
from src.scheduling.tasks import run_daily_nudge_pipeline


def main():
    parser = argparse.ArgumentParser(description="Anarock daily nudge pipeline")
    parser.add_argument("--seed-features", action="store_true", help="Recompute Redis features first")
    parser.add_argument("--estimate-only", action="store_true", help="Print volume math only")
    parser.add_argument("--run", action="store_true", help="Kick off daily pipeline via Celery task")
    args = parser.parse_args()

    estimate = DecisionEngine.estimate_daily_volume()

    print("\n=== Daily Nudge Volume ===")
    print(f"  Total users:              {estimate['total_users']:,}")
    print(f"  × opt-in (60%):           {estimate['after_opt_in']:,}")
    print(f"  × propensity ≥ 0.35 (40%): {estimate['after_propensity_filter']:,}")
    print(f"  × freq cap pass (80%):    {estimate['estimated_daily_nudges']:,}")
    print(f"  Realistic band:           {estimate['realistic_band']}")
    print(f"  Weekend spike:            {estimate['weekend_spike']}\n")

    if args.estimate_only:
        return

    if args.seed_features:
        count = compute_and_store_features()
        print(f"Recomputed features for {count} users")

    if args.run:
        result = run_daily_nudge_pipeline()
        print(f"Pipeline result: {json.dumps(result, indent=2)}")


if __name__ == "__main__":
    main()
