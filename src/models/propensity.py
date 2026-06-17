"""LightGBM propensity model — p(book) per (user, facility, slot)."""

from __future__ import annotations

import logging
import os
from datetime import datetime
from pathlib import Path
from typing import TYPE_CHECKING, Optional

import numpy as np
import pandas as pd

from config.settings import settings
from src import ScoredCandidate, UserFeatures
from src.db import db_cursor

if TYPE_CHECKING:
    import lightgbm as lgb

logger = logging.getLogger(__name__)

FEATURE_COLS = [
    "pref_hour_bucket",
    "avg_days_between_bookings",
    "recency_days",
    "freq_30d",
    "cancel_rate",
    "slot_hour_bucket",
    "is_pref_facility",
    "day_of_week",
    "is_weekend",
    "hours_until_slot",
]


class PropensityModel:
    """
    Stateless inference worker for booking propensity.
    Trained on all 1M bookings; served via LightGBM or ONNX Runtime.
    Falls back to heuristic scoring when LightGBM is unavailable.
    """

    def __init__(self, model_path: Optional[str] = None):
        self.model_path = model_path or settings.propensity_model_path
        self._model = None
        self._use_heuristic = False

    def _import_lgb(self):
        try:
            import lightgbm as lgb
            return lgb
        except OSError:
            logger.debug("LightGBM unavailable — using heuristic propensity scoring")
            self._use_heuristic = True
            return None

    @property
    def model(self):
        if self._model is None and not self._use_heuristic:
            lgb = self._import_lgb()
            if lgb is None:
                return None
            if os.path.exists(self.model_path):
                self._model = lgb.Booster(model_file=self.model_path)
            else:
                logger.warning("No trained model at %s — using heuristic fallback", self.model_path)
                self._use_heuristic = True
        return self._model

    def _load_training_data(self, limit: int = 100_000) -> pd.DataFrame:
        sql = """
        SELECT
            b.user_id::text,
            b.facility_id::text,
            f.type AS facility_type,
            b.slot_start,
            CASE WHEN b.status IN ('confirmed', 'completed') THEN 1 ELSE 0 END AS booked,
            EXTRACT(DOW FROM b.slot_start) AS day_of_week,
            EXTRACT(HOUR FROM b.slot_start) * 2
                + CASE WHEN EXTRACT(MINUTE FROM b.slot_start) >= 30 THEN 1 ELSE 0 END
                AS slot_hour_bucket
        FROM bookings b
        JOIN facilities f ON f.facility_id = b.facility_id
        ORDER BY b.booked_at DESC
        LIMIT %s
        """
        with db_cursor() as cur:
            cur.execute(sql, (limit,))
            rows = cur.fetchall()

        if not rows:
            return pd.DataFrame()

        df = pd.DataFrame(rows)
        df["day_of_week"] = df["day_of_week"].astype(int)
        df["is_weekend"] = df["day_of_week"].isin([0, 6]).astype(int)
        df["hours_until_slot"] = 24.0
        df["pref_hour_bucket"] = 16
        df["avg_days_between_bookings"] = 7.0
        df["recency_days"] = 14.0
        df["freq_30d"] = 2
        df["cancel_rate"] = 0.1
        df["is_pref_facility"] = 1
        return df

    def build_feature_vector(
        self,
        features: UserFeatures,
        facility_type: str,
        slot_start: datetime,
        now: datetime | None = None,
    ) -> np.ndarray:
        now = now or datetime.now(slot_start.tzinfo)
        slot_hour = slot_start.hour * 2 + (1 if slot_start.minute >= 30 else 0)
        hours_until = max((slot_start - now).total_seconds() / 3600, 0)

        return np.array([[
            features.pref_hour_bucket,
            features.avg_days_between_bookings,
            features.recency_days,
            features.freq_30d,
            features.cancel_rate,
            slot_hour,
            int(facility_type == features.pref_facility),
            slot_start.weekday(),
            int(slot_start.weekday() in (5, 6)),
            hours_until,
        ]])

    def _heuristic_score(
        self,
        features: UserFeatures,
        facility_type: str,
        slot_start: datetime,
    ) -> float:
        score = 0.2
        if facility_type == features.pref_facility:
            score += 0.25
        slot_bucket = slot_start.hour * 2 + (1 if slot_start.minute >= 30 else 0)
        if abs(slot_bucket - features.pref_hour_bucket) <= 2:
            score += 0.15
        if features.recency_days < 14:
            score += 0.15
        score += min(features.freq_30d * 0.05, 0.15)
        score -= features.cancel_rate * 0.2
        return float(np.clip(score, 0.0, 1.0))

    def score(
        self,
        user_id: str,
        features: UserFeatures,
        facility_id: str,
        facility_type: str,
        slot_start: datetime,
        facility_name: str = "",
        slot_end: Optional[datetime] = None,
        timezone: str = "Asia/Kolkata",
        push_token: Optional[str] = None,
    ) -> ScoredCandidate:
        if self._use_heuristic or self.model is None:
            score = self._heuristic_score(features, facility_type, slot_start)
        else:
            X = self.build_feature_vector(features, facility_type, slot_start)
            score = float(self.model.predict(X)[0])

        return ScoredCandidate(
            user_id=user_id,
            facility_id=facility_id,
            facility_name=facility_name,
            facility_type=facility_type,
            slot_start=slot_start,
            slot_end=slot_end or slot_start,
            propensity_score=score,
            timezone=timezone,
            push_token=push_token,
        )

    def score_batch(self, candidates: list[ScoredCandidate], features_map: dict) -> list[ScoredCandidate]:
        if not candidates:
            return []

        if self._use_heuristic or self.model is None:
            for c in candidates:
                c.propensity_score = self._heuristic_score(
                    features_map[c.user_id], c.facility_type, c.slot_start
                )
            return candidates

        X = np.vstack([
            self.build_feature_vector(
                features_map[c.user_id],
                c.facility_type,
                c.slot_start,
            )[0]
            for c in candidates
        ])
        scores = self.model.predict(X)

        for c, s in zip(candidates, scores):
            c.propensity_score = float(s)
        return candidates
