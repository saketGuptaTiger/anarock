"""Tests for the nudge system."""

import pytest

from src import user_partition
from src.engine.decision_engine import DecisionEngine


def test_daily_volume_estimate():
    est = DecisionEngine.estimate_daily_volume()
    assert est["estimated_daily_nudges"] == 19_200
    assert est["after_opt_in"] == 60_000


def test_user_partition_deterministic():
    p1 = user_partition("user-abc", 8)
    p2 = user_partition("user-abc", 8)
    assert p1 == p2
    assert 0 <= p1 < 8
