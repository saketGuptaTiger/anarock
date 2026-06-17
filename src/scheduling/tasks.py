"""Celery tasks — nudge delivery scheduling and daily pipeline."""

from __future__ import annotations

import json
import logging
from datetime import datetime, timezone

from src.scheduling.celery_app import celery_app
from src.db import db_cursor
from src.features.user_features import compute_and_store_features
from src.kafka.producer import publish_user_batches, KafkaProducer

logger = logging.getLogger(__name__)


@celery_app.task(name="src.scheduling.tasks.recompute_user_features", bind=True, max_retries=3)
def recompute_user_features(self):
    """Hourly: recompute user:{id}:features hashes in Redis."""
    try:
        count = compute_and_store_features()
        return {"users_updated": count}
    except Exception as exc:
        logger.exception("Feature recomputation failed")
        raise self.retry(exc=exc, countdown=60)


@celery_app.task(name="src.scheduling.tasks.schedule_nudge", bind=True, max_retries=5)
def schedule_nudge(self, nudge_payload: dict):
    """
    Pick up a scheduled nudge and deliver via push.
    Called with ETA = model's optimal send_at.
    """
    try:
        send_at = datetime.fromisoformat(nudge_payload["send_at"])
        now = datetime.now(timezone.utc)

        if send_at > now:
            # Re-schedule if we're early (shouldn't happen with ETA, but safety net)
            schedule_nudge.apply_async(args=[nudge_payload], eta=send_at)
            return {"status": "rescheduled", "send_at": str(send_at)}

        # Deliver push notification
        delivered = _deliver_push(nudge_payload)

        # Log to nudge_log (hot path → also emit to Kafka for Flink → S3)
        _log_nudge(nudge_payload, delivered)

        return {"status": "delivered" if delivered else "failed", "nudge_id": nudge_payload.get("nudge_id")}

    except Exception as exc:
        logger.exception("Nudge delivery failed for %s", nudge_payload.get("user_id"))
        raise self.retry(exc=exc, countdown=30 * (2 ** self.request.retries))


@celery_app.task(name="src.scheduling.tasks.run_daily_nudge_pipeline")
def run_daily_nudge_pipeline():
    """
    Daily decision engine kickoff:
      1. Fetch all opted-in users
      2. Publish user batches to Kafka
      3. Inference workers score and emit decisions
      4. Decision consumer schedules Celery delivery tasks
    """
    sql = """
    SELECT user_id::text, community_id::text, timezone, push_token
    FROM users
    WHERE nudge_opt_in = true AND push_token IS NOT NULL
    """
    with db_cursor() as cur:
        cur.execute(sql)
        users = [dict(row) for row in cur.fetchall()]

    batch_count = publish_user_batches(users)
    logger.info("Daily pipeline: published %d batches for %d users", batch_count, len(users))

    return {
        "total_users": len(users),
        "batches_published": batch_count,
        "estimated_nudges": int(len(users) * 0.60 * 0.40 * 0.80),
    }


@celery_app.task(name="src.scheduling.tasks.consume_nudge_decisions")
def consume_nudge_decisions():
    """
    Bridge task: read nudge decisions from Kafka and schedule Celery delivery.
    In production this runs as a dedicated consumer process; exposed as task for testing.
    """
    from confluent_kafka import Consumer

    from config.settings import settings

    consumer = Consumer({
        "bootstrap.servers": settings.kafka_bootstrap_servers,
        "group.id": "nudge-scheduler",
        "auto.offset.reset": "latest",
    })
    consumer.subscribe([settings.kafka_nudge_decisions_topic])

    scheduled = 0
    for _ in range(100):
        msg = consumer.poll(0.5)
        if msg is None:
            break
        if msg.error():
            continue

        nudge = json.loads(msg.value().decode("utf-8"))
        send_at = datetime.fromisoformat(nudge["send_at"])
        schedule_nudge.apply_async(args=[nudge], eta=send_at)
        scheduled += 1

    consumer.close()
    return {"scheduled": scheduled}


def _deliver_push(nudge: dict) -> bool:
    """Push notification delivery — integrate with FCM/APNs in production."""
    push_token = nudge.get("push_token")
    if not push_token:
        logger.warning("No push token for user %s", nudge.get("user_id"))
        return False

    logger.info(
        "PUSH → user=%s title=%r body=%r deep_link=%s scores=%s",
        nudge["user_id"],
        nudge["title"],
        nudge["body"],
        nudge["deep_link"],
        nudge.get("model_scores"),
    )
    return True


def _log_nudge(nudge: dict, delivered: bool) -> None:
    """Write to nudge_log + emit to Kafka for Flink → Parquet pipeline."""
    sql = """
    INSERT INTO nudge_log (nudge_id, user_id, facility_id, slot_start, sent_at, channel, model_score)
    VALUES (%s::uuid, %s::uuid, %s::uuid, %s, now(), %s, %s)
    """
    model_score = nudge.get("model_scores", {}).get("propensity")

    with db_cursor() as cur:
        cur.execute(sql, (
            nudge.get("nudge_id"),
            nudge["user_id"],
            nudge.get("facility_id"),
            nudge.get("slot_start"),
            nudge.get("channel", "push"),
            model_score,
        ))

    # Async path: Kafka → Flink → Parquet on S3 (zero write-amp on hot path)
    producer = KafkaProducer()
    producer.publish(
        "nudge.log",
        key=nudge["user_id"],
        value={
            "nudge_id": nudge.get("nudge_id"),
            "user_id": nudge["user_id"],
            "facility_id": nudge.get("facility_id"),
            "sent_at": datetime.now(timezone.utc).isoformat(),
            "delivered": delivered,
            "model_scores": nudge.get("model_scores"),
        },
    )
    producer.flush()
