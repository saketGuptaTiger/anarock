"""Hourly user feature recomputation → Redis hashes."""

from __future__ import annotations

import logging
from datetime import datetime, timezone

import redis

from config.settings import settings
from src.db import db_cursor
from src import redis_key_user_features, UserFeatures

logger = logging.getLogger(__name__)


def get_redis_client() -> redis.Redis:
    return redis.Redis(
        host=settings.redis_host,
        port=settings.redis_port,
        db=settings.redis_db,
        decode_responses=True,
    )


FEATURES_SQL = """
WITH user_bookings AS (
    SELECT
        b.user_id,
        b.facility_id,
        f.type AS facility_type,
        b.status,
        b.slot_start,
        b.booked_at,
        EXTRACT(HOUR FROM b.slot_start AT TIME ZONE u.timezone) * 2
            + CASE WHEN EXTRACT(MINUTE FROM b.slot_start AT TIME ZONE u.timezone) >= 30
                   THEN 1 ELSE 0 END AS hour_bucket
    FROM bookings b
    JOIN users u ON u.user_id = b.user_id
    JOIN facilities f ON f.facility_id = b.facility_id
    WHERE b.booked_at >= now() - interval '90 days'
),
agg AS (
    SELECT
        ub.user_id,
        MODE() WITHIN GROUP (ORDER BY ub.facility_type) AS pref_facility,
        MODE() WITHIN GROUP (ORDER BY ub.hour_bucket)::int AS pref_hour_bucket,
        COUNT(*) FILTER (WHERE ub.status != 'cancelled') AS total_bookings,
        COUNT(*) FILTER (WHERE ub.status = 'cancelled') AS cancelled,
        COUNT(*) FILTER (
            WHERE ub.booked_at >= now() - interval '30 days'
              AND ub.status != 'cancelled'
        ) AS freq_30d,
        MAX(ub.booked_at) AS last_booking_at
    FROM user_bookings ub
    GROUP BY ub.user_id
)
SELECT
    u.user_id::text,
    COALESCE(a.pref_facility, 'badminton') AS pref_facility,
    COALESCE(a.pref_hour_bucket, 16) AS pref_hour_bucket,
    CASE
        WHEN a.total_bookings > 1
        THEN 90.0 / GREATEST(a.total_bookings - 1, 1)
        ELSE 14.0
    END AS avg_days_between_bookings,
    COALESCE(
        EXTRACT(EPOCH FROM (now() - a.last_booking_at)) / 86400.0,
        30.0
    ) AS recency_days,
    COALESCE(a.freq_30d, 0)::int AS freq_30d,
    CASE
        WHEN COALESCE(a.total_bookings, 0) > 0
        THEN a.cancelled::float / a.total_bookings
        ELSE 0.0
    END AS cancel_rate
FROM users u
LEFT JOIN agg a ON a.user_id = u.user_id
WHERE u.nudge_opt_in = true;
"""


def compute_and_store_features(batch_size: int = 1000) -> int:
    """
    Recompute all user features from bookings and write to Redis.
    Called hourly by Celery beat task.
    Returns count of users updated.
    """
    r = get_redis_client()
    updated = 0

    with db_cursor() as cur:
        cur.execute(FEATURES_SQL)
        rows = cur.fetchall()

    pipe = r.pipeline()
    for row in rows:
        features = UserFeatures(
            pref_facility=row["pref_facility"],
            pref_hour_bucket=int(row["pref_hour_bucket"]),
            avg_days_between_bookings=float(row["avg_days_between_bookings"]),
            recency_days=float(row["recency_days"]),
            freq_30d=int(row["freq_30d"]),
            cancel_rate=float(row["cancel_rate"]),
        )
        key = redis_key_user_features(row["user_id"])
        pipe.hset(key, mapping=features.model_dump())
        pipe.expire(key, 86400 * 2)  # 48h TTL, refreshed hourly
        updated += 1

        if updated % batch_size == 0:
            pipe.execute()
            pipe = r.pipeline()

    if updated % batch_size != 0:
        pipe.execute()

    logger.info("Updated features for %d users at %s", updated, datetime.now(timezone.utc))
    return updated


def fetch_user_features(r: redis.Redis, user_id: str) -> UserFeatures:
    """HGETALL — O(1) feature read for inference workers."""
    data = r.hgetall(redis_key_user_features(user_id))
    if not data:
        return UserFeatures()
    return UserFeatures(
        pref_facility=data.get("pref_facility", "badminton"),
        pref_hour_bucket=int(data.get("pref_hour_bucket", 16)),
        avg_days_between_bookings=float(data.get("avg_days_between_bookings", 7.0)),
        recency_days=float(data.get("recency_days", 30.0)),
        freq_30d=int(data.get("freq_30d", 0)),
        cancel_rate=float(data.get("cancel_rate", 0.0)),
    )
