"""Kafka decision consumer — bridges nudge.decisions → Celery delivery."""

from __future__ import annotations

import json
import logging
import os
import signal
import sys
from datetime import datetime, timezone

from confluent_kafka import Consumer, KafkaError

from config.settings import settings
from src.scheduling.tasks import _deliver_push, _log_nudge, schedule_nudge

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(name)s %(levelname)s %(message)s")
logger = logging.getLogger(__name__)

_running = True
IMMEDIATE = os.environ.get("DECISION_DELIVERY_MODE", "scheduled") == "immediate"


def _shutdown(signum, frame):
    global _running
    logger.info("Shutting down decision consumer...")
    _running = False


def _handle_nudge(nudge: dict) -> None:
    if IMMEDIATE:
        if _deliver_push(nudge):
            _log_nudge(nudge, delivered=True)
            logger.info("Delivered nudge %s immediately", nudge.get("nudge_id"))
        return

    send_at = datetime.fromisoformat(nudge["send_at"])
    now = datetime.now(timezone.utc)
    if send_at <= now:
        schedule_nudge.apply(args=[nudge])
    else:
        schedule_nudge.apply_async(args=[nudge], eta=send_at)
    logger.info("Scheduled nudge %s for %s", nudge.get("nudge_id"), send_at)


def main() -> None:
    signal.signal(signal.SIGINT, _shutdown)
    signal.signal(signal.SIGTERM, _shutdown)

    consumer = Consumer({
        "bootstrap.servers": settings.kafka_bootstrap_servers,
        "group.id": "nudge-decision-consumer",
        "auto.offset.reset": "earliest",
        "enable.auto.commit": True,
    })
    consumer.subscribe([settings.kafka_nudge_decisions_topic])
    logger.info(
        "Decision consumer started on %s (mode=%s)",
        settings.kafka_nudge_decisions_topic,
        "immediate" if IMMEDIATE else "scheduled",
    )

    while _running:
        msg = consumer.poll(1.0)
        if msg is None:
            continue
        if msg.error():
            if msg.error().code() == KafkaError._PARTITION_EOF:
                continue
            logger.error("Consumer error: %s", msg.error())
            continue
        try:
            nudge = json.loads(msg.value().decode("utf-8"))
            _handle_nudge(nudge)
        except Exception:
            logger.exception("Failed to process decision")

    consumer.close()


if __name__ == "__main__":
    main()
