"""In-process stand-ins for Kafka inference workers and Celery delivery (local dev)."""

from __future__ import annotations

import json
import logging
import os
from datetime import datetime, timezone

# Suppress OpenBLAS threadpool warning from implicit ALS on macOS
os.environ.setdefault("OPENBLAS_NUM_THREADS", "1")
os.environ.setdefault("OMP_NUM_THREADS", "1")

from confluent_kafka import Consumer, KafkaError

from config.settings import settings
from src.engine.decision_engine import DecisionEngine
from src.kafka.producer import KafkaProducer
from src.scheduling.tasks import _deliver_push, _log_nudge

logger = logging.getLogger(__name__)


def run_dummy_inference_worker(max_batches: int = 50, timeout_sec: float = 5.0) -> dict:
    """
    Dummy inference worker: consume user_batches → score → emit decisions.
    Same logic as src.kafka.inference_worker, but runs once in-process.
    """
    engine = DecisionEngine()
    output = KafkaProducer()
    consumer = Consumer({
        "bootstrap.servers": settings.kafka_bootstrap_servers,
        "group.id": "dummy-inference-smoke",
        "auto.offset.reset": "earliest",
        "enable.auto.commit": True,
    })
    consumer.subscribe([settings.kafka_user_batch_topic])

    batches = 0
    users_seen = 0
    decisions_emitted = 0
    idle_polls = 0

    while batches < max_batches and idle_polls < 3:
        msg = consumer.poll(timeout_sec)
        if msg is None:
            idle_polls += 1
            continue
        if msg.error():
            if msg.error().code() == KafkaError._PARTITION_EOF:
                continue
            raise RuntimeError(msg.error())

        idle_polls = 0
        batch_payload = json.loads(msg.value().decode("utf-8"))
        users = batch_payload["users"]
        decisions = engine.process_batch(users)

        for decision in decisions:
            out = decision.model_dump()
            out["push_token"] = next(
                (u.get("push_token") for u in users if u["user_id"] == decision.user_id),
                None,
            )
            output.publish(
                settings.kafka_nudge_decisions_topic,
                key=decision.user_id,
                value=out,
            )
            decisions_emitted += 1

        output.flush()
        batches += 1
        users_seen += len(users)
        logger.info(
            "Dummy inference: batch %s — %d users → %d nudges",
            batch_payload.get("batch_index", batches - 1),
            len(users),
            len(decisions),
        )

    consumer.close()
    return {
        "batches_processed": batches,
        "users_scored": users_seen,
        "decisions_emitted": decisions_emitted,
    }


def run_dummy_celery_delivery(max_nudges: int = 500, timeout_sec: float = 5.0) -> dict:
    """
    Dummy Celery worker: consume decisions → deliver push → write nudge_log.
    Bypasses ETA scheduling so nudges deliver immediately in smoke tests.
    """
    consumer = Consumer({
        "bootstrap.servers": settings.kafka_bootstrap_servers,
        "group.id": "dummy-delivery-smoke",
        "auto.offset.reset": "earliest",
        "enable.auto.commit": True,
    })
    consumer.subscribe([settings.kafka_nudge_decisions_topic])

    delivered = 0
    failed = 0
    idle_polls = 0

    while delivered + failed < max_nudges and idle_polls < 3:
        msg = consumer.poll(timeout_sec)
        if msg is None:
            idle_polls += 1
            continue
        if msg.error():
            if msg.error().code() == KafkaError._PARTITION_EOF:
                continue
            raise RuntimeError(msg.error())

        idle_polls = 0
        nudge = json.loads(msg.value().decode("utf-8"))
        ok = _deliver_push(nudge)
        if ok:
            _log_nudge(nudge, delivered=True)
            delivered += 1
        else:
            failed += 1

    consumer.close()
    return {"delivered": delivered, "failed": failed}


def run_ml_only(user_limit: int = 5) -> dict:
    """Exercise propensity + send-time + ranker without Kafka."""
    from src.db import db_cursor

    with db_cursor() as cur:
        cur.execute(
            """
            SELECT user_id::text, community_id::text, timezone, push_token
            FROM users WHERE nudge_opt_in = true AND push_token IS NOT NULL
            LIMIT %s
            """,
            (user_limit,),
        )
        users = [dict(row) for row in cur.fetchall()]

    engine = DecisionEngine()
    decisions = engine.process_batch(users)
    return {
        "users_tested": len(users),
        "nudges_generated": len(decisions),
        "sample": decisions[0].model_dump() if decisions else None,
    }
