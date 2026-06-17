"""Shared data models and database utilities."""

from __future__ import annotations

import uuid
from dataclasses import dataclass, field
from datetime import datetime
from typing import Any, Optional

from pydantic import BaseModel, Field


class UserFeatures(BaseModel):
    """Redis hash: user:{id}:features"""

    pref_facility: str = ""
    pref_hour_bucket: int = 16  # default 8 AM = bucket 16 (30-min slots)
    avg_days_between_bookings: float = 7.0
    recency_days: float = 30.0
    freq_30d: int = 0
    cancel_rate: float = 0.0


class ModelScores(BaseModel):
    propensity: float
    send_time_window: str
    rank_position: int


class NudgeDecision(BaseModel):
    """Output of the decision engine — one nudge to send."""

    user_id: str
    send_at: datetime
    channel: str = "push"
    title: str
    body: str
    deep_link: str
    facility_id: str
    slot_start: datetime
    model_scores: ModelScores
    nudge_id: str = Field(default_factory=lambda: str(uuid.uuid4()))


class NudgeLogEntry(BaseModel):
    nudge_id: str
    user_id: str
    facility_id: Optional[str]
    slot_start: Optional[datetime]
    sent_at: datetime
    channel: str
    opened: bool = False
    booked: bool = False
    model_score: Optional[float] = None


@dataclass
class FacilitySlot:
    facility_id: str
    facility_name: str
    facility_type: str
    slot_start: datetime
    slot_end: datetime
    community_id: str


@dataclass
class ScoredCandidate:
    user_id: str
    facility_id: str
    facility_name: str
    facility_type: str
    slot_start: datetime
    slot_end: datetime
    propensity_score: float
    rank_position: int = 0
    timezone: str = "Asia/Kolkata"
    push_token: Optional[str] = None


def redis_key_user_features(user_id: str) -> str:
    return f"user:{user_id}:features"


def user_partition(user_id: str, num_partitions: int) -> int:
    """Kafka partition assignment: user_id % N."""
    return hash(user_id) % num_partitions
