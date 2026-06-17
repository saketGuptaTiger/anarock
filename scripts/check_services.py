#!/usr/bin/env python3
"""Verify Postgres, Redis, and Kafka are reachable before running scripts."""

from __future__ import annotations

import socket
import subprocess
import sys


SERVICES = [
    ("PostgreSQL", "localhost", 5432, "docker compose up -d postgres"),
    ("Redis", "localhost", 6379, "docker compose up -d redis"),
    ("Kafka", "localhost", 9092, "docker compose up -d kafka"),
]


def port_open(host: str, port: int, timeout: float = 2.0) -> bool:
    try:
        with socket.create_connection((host, port), timeout=timeout):
            return True
    except OSError:
        return False


def docker_running() -> bool:
    try:
        result = subprocess.run(
            ["docker", "info"],
            capture_output=True,
            timeout=5,
        )
        return result.returncode == 0
    except (FileNotFoundError, subprocess.TimeoutExpired):
        return False


def main() -> int:
    print("Checking Anarock services...\n")

    if not docker_running():
        print("Docker is not running.")
        print("  1. Open Docker Desktop and wait until it says 'Running'")
        print("  2. Then run:  docker compose up -d postgres redis")
        print("  3. Re-run this check:  python scripts/check_services.py\n")
        return 1

    all_ok = True
    for name, host, port, fix in SERVICES:
        ok = port_open(host, port)
        status = "OK" if ok else "NOT REACHABLE"
        print(f"  [{status}] {name} ({host}:{port})")
        if not ok:
            all_ok = False
            print(f"           Fix: {fix}")

    print()
    if all_ok:
        print("All services are up. You can run seed_data.py and the pipeline.")
        return 0

    print("Start missing services:")
    print("  cd /Users/saket/Downloads/anarock")
    print("  docker compose up -d postgres redis")
    print("\nWait ~10 seconds, then run this script again.")
    return 1


if __name__ == "__main__":
    sys.exit(main())
