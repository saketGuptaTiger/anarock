"""Content ranker — ALS matrix factorisation for top-3 (facility, slot) pairs."""

from __future__ import annotations

import logging
import os
import pickle
from datetime import datetime, timedelta
from pathlib import Path
from zoneinfo import ZoneInfo

import numpy as np
from scipy.sparse import csr_matrix

from config.settings import settings
from src import ScoredCandidate, UserFeatures
from src.db import db_cursor

logger = logging.getLogger(__name__)


class ContentRanker:
    """
    Matrix factorisation (ALS) on booking history co-occurrence.
    Ranks candidate (user, facility, slot) pairs; returns top-3.
    """

    def __init__(self, model_path: str | None = None):
        self.model_path = model_path or settings.content_ranker_model_path
        self._user_map: dict[str, int] = {}
        self._item_map: dict[str, int] = {}
        self._user_factors: np.ndarray | None = None
        self._item_factors: np.ndarray | None = None
        self._loaded = False

    def _load_or_train(self) -> None:
        if self._loaded:
            return

        if os.path.exists(self.model_path):
            with open(self.model_path, "rb") as f:
                data = pickle.load(f)
            self._user_map = data["user_map"]
            self._item_map = data["item_map"]
            self._user_factors = data["user_factors"]
            self._item_factors = data["item_factors"]
            self._loaded = True
            return

        logger.info("Training fallback ALS content ranker...")
        self._train_from_db()
        self._loaded = True

    def _train_from_db(self) -> None:
        sql = """
        SELECT
            b.user_id::text AS user_id,
            b.facility_id::text AS facility_id,
            COUNT(*) AS cnt
        FROM bookings b
        WHERE b.status IN ('confirmed', 'completed')
          AND b.booked_at >= now() - interval '180 days'
        GROUP BY b.user_id, b.facility_id
        """
        with db_cursor() as cur:
            cur.execute(sql)
            rows = cur.fetchall()

        if not rows:
            self._user_factors = np.zeros((1, 16))
            self._item_factors = np.zeros((1, 16))
            return

        users = sorted({r["user_id"] for r in rows})
        items = sorted({r["facility_id"] for r in rows})
        self._user_map = {u: i for i, u in enumerate(users)}
        self._item_map = {it: i for i, it in enumerate(items)}

        rows_idx = [self._user_map[r["user_id"]] for r in rows]
        cols_idx = [self._item_map[r["facility_id"]] for r in rows]
        data = [r["cnt"] for r in rows]

        matrix = csr_matrix(
            (data, (rows_idx, cols_idx)),
            shape=(len(users), len(items)),
        )

        try:
            import implicit
            import warnings
            with warnings.catch_warnings():
                warnings.filterwarnings("ignore", message="OpenBLAS is configured")
                model = implicit.als.AlternatingLeastSquares(
                    factors=16, iterations=15, regularization=0.01
                )
                model.fit(matrix)
            self._user_factors = model.user_factors
            self._item_factors = model.item_factors
        except ImportError:
            logger.warning("implicit not available — using popularity fallback")
            self._user_factors = np.random.randn(len(users), 16) * 0.01
            self._item_factors = np.random.randn(len(items), 16) * 0.01

        Path(self.model_path).parent.mkdir(parents=True, exist_ok=True)
        with open(self.model_path, "wb") as f:
            pickle.dump({
                "user_map": self._user_map,
                "item_map": self._item_map,
                "user_factors": self._user_factors,
                "item_factors": self._item_factors,
            }, f)

    def _collaborative_score(self, user_id: str, facility_id: str) -> float:
        self._load_or_train()
        u_idx = self._user_map.get(user_id)
        i_idx = self._item_map.get(facility_id)

        if u_idx is not None and i_idx is not None:
            return float(np.dot(self._user_factors[u_idx], self._item_factors[i_idx]))

        return 0.0

    def _heuristic_score(self, features: UserFeatures, facility_type: str, slot_start: datetime) -> float:
        score = 0.0
        if facility_type == features.pref_facility:
            score += 0.5
        slot_bucket = slot_start.hour * 2 + (1 if slot_start.minute >= 30 else 0)
        if abs(slot_bucket - features.pref_hour_bucket) <= 2:
            score += 0.3
        score += min(features.freq_30d * 0.05, 0.2)
        return score

    def rank(
        self,
        user_id: str,
        features: UserFeatures,
        candidates: list[ScoredCandidate],
        top_k: int | None = None,
    ) -> list[ScoredCandidate]:
        """Return top-k candidates ranked by collaborative + heuristic score."""
        top_k = top_k or settings.content_rank_top_k
        if not candidates:
            return []

        scored = []
        for c in candidates:
            collab = self._collaborative_score(user_id, c.facility_id)
            heuristic = self._heuristic_score(features, c.facility_type, c.slot_start)
            combined = 0.6 * collab + 0.4 * heuristic + c.propensity_score * 0.1
            scored.append((combined, c))

        scored.sort(key=lambda x: x[0], reverse=True)

        result = []
        for rank, (_, c) in enumerate(scored[:top_k], start=1):
            c.rank_position = rank
            result.append(c)
        return result

    @staticmethod
    def generate_slot_candidates(
        user_id: str,
        community_id: str,
        features: UserFeatures,
        timezone: str = "Asia/Kolkata",
        days_ahead: int = 1,
    ) -> list[ScoredCandidate]:
        """Generate candidate (facility, slot) pairs from available inventory."""
        sql = """
        SELECT
            f.facility_id::text,
            f.name,
            f.type,
            f.slot_duration_mins,
            f.open_from,
            f.open_to
        FROM facilities f
        WHERE f.community_id = %s::uuid
        """
        with db_cursor() as cur:
            cur.execute(sql, (community_id,))
            facilities = cur.fetchall()

        tz = ZoneInfo(timezone)
        target_date = datetime.now(tz).date() + timedelta(days=days_ahead)
        candidates = []

        for fac in facilities:
            open_h, open_m = map(int, str(fac["open_from"]).split(":")[:2])
            close_h, close_m = map(int, str(fac["open_to"]).split(":")[:2])
            duration = fac["slot_duration_mins"]

            slot_start = datetime.combine(target_date, datetime.min.time(), tzinfo=tz).replace(
                hour=open_h, minute=open_m
            )
            close_time = datetime.combine(target_date, datetime.min.time(), tzinfo=tz).replace(
                hour=close_h, minute=close_m
            )

            while slot_start + timedelta(minutes=duration) <= close_time:
                # Prefer slots near user's preferred hour
                bucket = slot_start.hour * 2 + (1 if slot_start.minute >= 30 else 0)
                if abs(bucket - features.pref_hour_bucket) <= 4 or fac["type"] == features.pref_facility:
                    candidates.append(ScoredCandidate(
                        user_id=user_id,
                        facility_id=fac["facility_id"],
                        facility_name=fac["name"],
                        facility_type=fac["type"],
                        slot_start=slot_start,
                        slot_end=slot_start + timedelta(minutes=duration),
                        propensity_score=0.0,
                        timezone=timezone,
                    ))
                slot_start += timedelta(minutes=duration)

        return candidates
