"""Decision engine — orchestrates all three models into nudge decisions."""

from __future__ import annotations

import logging
from datetime import datetime, timedelta, timezone

from config.settings import settings
from src import NudgeDecision, ModelScores, ScoredCandidate, UserFeatures
from src.db import db_cursor
from src.features.user_features import fetch_user_features, get_redis_client
from src.models.propensity import PropensityModel
from src.models.send_time import SendTimeModel
from src.models.content_ranker import ContentRanker

logger = logging.getLogger(__name__)


class FrequencyCap:
    """≤1 nudge per 48h per user — checked against nudge_log."""

    def __init__(self, cap_hours: int = settings.frequency_cap_hours):
        self.cap_hours = cap_hours

    def filter_users(self, user_ids: list[str]) -> set[str]:
        if not user_ids:
            return set()

        sql = """
        SELECT user_id::text
        FROM nudge_log
        WHERE user_id = ANY(%s::uuid[])
          AND sent_at >= now() - interval '%s hours'
        GROUP BY user_id
        HAVING COUNT(*) >= %s
        """
        with db_cursor() as cur:
            cur.execute(sql, (user_ids, self.cap_hours, settings.max_nudges_per_cap_window))
            capped = {row["user_id"] for row in cur.fetchall()}

        return set(user_ids) - capped


class DecisionEngine:
    """
    Daily pipeline:
      100k users × 0.60 opt-in × 0.40 propensity ≥ 0.35 × 0.80 freq cap
      ≈ 19,200 nudges/day (band: 15k–25k)
    """

    def __init__(self):
        self.propensity = PropensityModel()
        self.send_time = SendTimeModel()
        self.ranker = ContentRanker()
        self.freq_cap = FrequencyCap()
        self.redis = get_redis_client()

    def _build_nudge_content(self, candidate: ScoredCandidate) -> tuple[str, str, str]:
        slot = candidate.slot_start.strftime("%-I %p").replace(" 0", " ")
        end = candidate.slot_end.strftime("%-I %p").replace(" 0", " ")
        date_str = candidate.slot_start.strftime("%Y-%m-%d")
        time_str = candidate.slot_start.strftime("%H:%M")

        title = f"{candidate.facility_type.title()} court available!"
        body = (
            f"{candidate.facility_name} is open {slot}–{end} tomorrow — your usual slot."
        )
        deep_link = (
            f"/book/facility/{candidate.facility_type}-{candidate.facility_name}/"
            f"slot/{date_str}T{time_str}"
        )
        return title, body, deep_link

    def process_user(
        self,
        user_id: str,
        community_id: str,
        user_timezone: str,
        push_token: str | None,
    ) -> NudgeDecision | None:
        features = fetch_user_features(self.redis, user_id)

        candidates = ContentRanker.generate_slot_candidates(
            user_id, community_id, features, user_timezone
        )
        if not candidates:
            return None

        for c in candidates:
            scored = self.propensity.score(
                user_id=user_id,
                features=features,
                facility_id=c.facility_id,
                facility_type=c.facility_type,
                slot_start=c.slot_start,
                facility_name=c.facility_name,
                slot_end=c.slot_end,
                timezone=user_timezone,
                push_token=push_token,
            )
            c.propensity_score = scored.propensity_score

        above_threshold = [
            c for c in candidates
            if c.propensity_score >= settings.propensity_threshold
        ]
        if not above_threshold:
            return None

        ranked = self.ranker.rank(user_id, features, above_threshold, top_k=1)
        if not ranked:
            return None

        best = ranked[0]
        send_at, window = self.send_time.compute_send_at(user_id, user_timezone)
        title, body, deep_link = self._build_nudge_content(best)

        return NudgeDecision(
            user_id=user_id,
            send_at=send_at,
            channel="push",
            title=title,
            body=body,
            deep_link=deep_link,
            facility_id=best.facility_id,
            slot_start=best.slot_start,
            model_scores=ModelScores(
                propensity=round(best.propensity_score, 2),
                send_time_window=window,
                rank_position=best.rank_position,
            ),
        )

    def process_batch(self, user_rows: list[dict]) -> list[NudgeDecision]:
        """Process a batch of users — called by Kafka inference workers."""
        user_ids = [r["user_id"] for r in user_rows]
        self.send_time.load_histograms(user_ids)

        allowed = self.freq_cap.filter_users(user_ids)
        decisions: list[NudgeDecision] = []

        for row in user_rows:
            if row["user_id"] not in allowed:
                continue
            try:
                decision = self.process_user(
                    user_id=row["user_id"],
                    community_id=row["community_id"],
                    user_timezone=row.get("timezone", "Asia/Kolkata"),
                    push_token=row.get("push_token"),
                )
                if decision:
                    decisions.append(decision)
            except Exception:
                logger.exception("Failed to process user %s", row["user_id"])

        return decisions

    @staticmethod
    def estimate_daily_volume(
        total_users: int = 100_000,
        opt_in_rate: float = 0.60,
        propensity_pass_rate: float = 0.40,
        freq_cap_pass_rate: float = 0.80,
    ) -> dict:
        """Return the daily nudge volume math."""
        after_opt_in = int(total_users * opt_in_rate)
        after_propensity = int(after_opt_in * propensity_pass_rate)
        final = int(after_propensity * freq_cap_pass_rate)
        return {
            "total_users": total_users,
            "after_opt_in": after_opt_in,
            "after_propensity_filter": after_propensity,
            "estimated_daily_nudges": final,
            "realistic_band": "15,000 – 25,000",
            "weekend_spike": "30–40%",
        }
