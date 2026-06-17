"""Send-time model — empirical histogram over 48 half-hour buckets."""

from __future__ import annotations

import logging
import random
from datetime import datetime, timedelta, time
from zoneinfo import ZoneInfo

import numpy as np

from config.settings import settings
from src.db import db_cursor

logger = logging.getLogger(__name__)

BUCKETS = settings.send_time_buckets  # 48 × 30-min windows


class SendTimeModel:
    """
    Fits a probability curve over 48 half-hour buckets from nudge_log open times.
    New users: default 8 AM local + ε-greedy exploration.
    """

    def __init__(self):
        self._histograms: dict[str, np.ndarray] = {}

    def _bucket_index(self, dt: datetime, tz: ZoneInfo) -> int:
        local = dt.astimezone(tz)
        return local.hour * 2 + (1 if local.minute >= 30 else 0)

    def _bucket_to_time(self, bucket: int) -> time:
        hour = bucket // 2
        minute = 30 if bucket % 2 else 0
        return time(hour=hour, minute=minute)

    def _format_window(self, bucket: int) -> str:
        start = self._bucket_to_time(bucket)
        end_minute = start.minute + 30
        end_hour = start.hour + (1 if end_minute >= 60 else 0)
        end_minute = end_minute % 60
        return f"{start.strftime('%H:%M')}–{time(end_hour, end_minute).strftime('%H:%M')}"

    def load_histograms(self, user_ids: list[str] | None = None) -> None:
        """Batch-load open-time histograms from nudge_log."""
        sql = """
        SELECT
            nl.user_id::text,
            nl.sent_at,
            u.timezone
        FROM nudge_log nl
        JOIN users u ON u.user_id = nl.user_id
        WHERE nl.opened = true
          AND nl.sent_at >= now() - interval '90 days'
        """
        params: tuple = ()
        if user_ids:
            sql += " AND nl.user_id = ANY(%s::uuid[])"
            params = (user_ids,)

        with db_cursor() as cur:
            cur.execute(sql, params)
            rows = cur.fetchall()

        histograms: dict[str, np.ndarray] = {}
        for row in rows:
            uid = row["user_id"]
            tz = ZoneInfo(row["timezone"])
            bucket = self._bucket_index(row["sent_at"], tz)
            if uid not in histograms:
                histograms[uid] = np.zeros(BUCKETS)
            histograms[uid][bucket] += 1

        # Laplace smoothing
        for uid, hist in histograms.items():
            hist += 1.0
            hist /= hist.sum()
            self._histograms[uid] = hist

        logger.info("Loaded send-time histograms for %d users", len(self._histograms))

    def best_bucket(self, user_id: str, timezone: str = "Asia/Kolkata") -> int:
        """
        Pick peak bucket from histogram.
        ε-greedy: with probability ε, explore a random bucket (for new users).
        """
        if random.random() < settings.send_time_epsilon:
            return random.randint(0, BUCKETS - 1)

        hist = self._histograms.get(user_id)
        if hist is not None:
            return int(np.argmax(hist))

        # New user default: 8 AM local = bucket 16
        return settings.send_time_default_hour * 2

    def compute_send_at(
        self,
        user_id: str,
        timezone: str = "Asia/Kolkata",
        reference_date: datetime | None = None,
    ) -> tuple[datetime, str]:
        """
        Returns (send_at datetime in UTC, window label).
        send_at is today or tomorrow depending on whether the window has passed.
        """
        tz = ZoneInfo(timezone)
        now = reference_date or datetime.now(tz)
        bucket = self.best_bucket(user_id, timezone)
        window_label = self._format_window(bucket)

        send_time = self._bucket_to_time(bucket)
        send_at = datetime.combine(now.date(), send_time, tzinfo=tz)

        if send_at <= now:
            send_at += timedelta(days=1)

        return send_at.astimezone(ZoneInfo("UTC")), window_label
